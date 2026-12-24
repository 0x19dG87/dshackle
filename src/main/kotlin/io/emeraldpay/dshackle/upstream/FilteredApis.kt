/**
 * Copyright (c) 2020 EmeraldPay, Inc
 * Copyright (c) 2019 ETCDEV GmbH
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.Global
import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.micrometer.core.instrument.DistributionSummary
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.Tag
import org.reactivestreams.Subscriber
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import java.time.Duration
import java.util.EnumMap
import java.util.Optional
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.Lock
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

class FilteredApis(
    val chain: Chain,
    private val allUpstreams: List<Upstream>,
    matcher: Selector.Matcher,
    private val pos: Int,
    private val retries: Int,
    sort: Selector.Sort = Selector.Sort.default,
) : ApiSource {
    private val internalMatcher: Selector.Matcher

    companion object {
        private val log = LoggerFactory.getLogger(FilteredApis::class.java)

        private const val DEFAULT_RETRY_LIMIT = 3

        private const val metricsCode = "select"

        // Throttle rate-limit log messages to at most once per second per upstream across all threads
        private val lastRateLimitLogTime = ConcurrentHashMap<String, Long>()
        private const val RATE_LIMIT_LOG_INTERVAL_MS = 1_000L

        private fun shouldLogRateLimit(upstreamId: String): Boolean {
            val now = System.currentTimeMillis()
            // compute() is atomic per key — only the first thread in each interval updates and returns `now`
            return lastRateLimitLogTime.compute(upstreamId) { _, last ->
                if (last == null || now - last >= RATE_LIMIT_LOG_INTERVAL_MS) now else last
            } == now
        }

        @JvmStatic
        fun <T> startFrom(upstreams: List<T>, pos: Int): List<T> {
            return if (upstreams.size <= 1 || pos == 0) {
                upstreams
            } else {
                val safePosition = pos % upstreams.size
                upstreams.subList(safePosition, upstreams.size) + upstreams.subList(0, safePosition)
            }
        }

        // request() and resolve() come from the reader's threads, at times two at once
        private val EMIT_RETRY = Duration.ofMillis(100)

        // the deadline of a busy-looping handler starts when it is made, so one is made per emit
        private fun emitRetry() = Sinks.EmitFailureHandler.busyLooping(EMIT_RETRY)

        private val metrics = EnumMap<Chain, Monitoring>(Chain::class.java)
        private val metricsSetup: Lock = ReentrantLock()
    }

    constructor(
        chain: Chain,
        allUpstreams: List<Upstream>,
        matcher: Selector.Matcher,
        pos: Int,
    ) : this(chain, allUpstreams, matcher, pos, DEFAULT_RETRY_LIMIT)

    constructor(
        chain: Chain,
        allUpstreams: List<Upstream>,
        upstreamFilter: Selector.UpstreamFilter,
        pos: Int,
    ) : this(chain, allUpstreams, upstreamFilter.matcher, pos, DEFAULT_RETRY_LIMIT, upstreamFilter.sort)

    constructor(
        chain: Chain,
        allUpstreams: List<Upstream>,
        matcher: Selector.Matcher,
    ) : this(chain, allUpstreams, matcher, 0, DEFAULT_RETRY_LIMIT)

    private val primaryUpstreams: List<Upstream> = allUpstreams.filter {
        it.getRole() == UpstreamsConfig.UpstreamRole.PRIMARY
    }.let {
        startFrom(it, pos)
    }.sortedWith(sort.comparator)
    private val secondaryUpstreams: List<Upstream> = allUpstreams.filter {
        it.getRole() == UpstreamsConfig.UpstreamRole.SECONDARY
    }.let {
        startFrom(it, pos)
    }.sortedWith(sort.comparator)
    private val fallbackUpstreams: List<Upstream>
    private val standardWithFallback: List<Upstream>

    private val counter: AtomicInteger = AtomicInteger(0)

    @Volatile
    private var started = false
    private val control = Sinks.many().unicast().onBackpressureBuffer<Boolean>()
    private val resolved = Sinks.empty<Void>()

    @Volatile
    private var upstreamsMatchesResponse: UpstreamsMatchesResponse? = UpstreamsMatchesResponse()

    // The rounds run one at a time, but a round after a wait runs on the timer thread
    // and the reader reports failures from its own threads, so the state is kept thread-safe
    @Volatile
    private var round: List<Upstream> = emptyList()

    @Volatile
    private var cursor = 0

    private val wait = RateLimitWait.Request(chain)

    // candidates looked at, for the select.tried metric
    private val checked = AtomicInteger(0)

    // Upstreams called, to prioritize untried ones in retries; kept for the whole request
    private val triedUpstreams: MutableSet<String> = ConcurrentHashMap.newKeySet()

    // Upstreams the matcher rejected in this round; checked again after a wait
    private val rejectedUpstreams: MutableSet<String> = ConcurrentHashMap.newKeySet()

    // Upstreams found without a free permit in this round to skip them silently on retries
    private val rateLimitedUpstreams: MutableSet<String> = ConcurrentHashMap.newKeySet()

    // Of those, the ones never called: a permit is reserved on one of them for the end of a wait
    private val waitFor: MutableList<Upstream> = java.util.Collections.synchronizedList(ArrayList())

    // Permits taken for the upstreams emitted, to give back when the call is not sent
    private val permits = ConcurrentHashMap<String, List<UpstreamRateLimiter>>()

    // Upstreams skipped before their height and methods were checked: without them
    // the recorded mismatches don't tell whether the data exists
    @Volatile
    private var rateLimited = false

    @Volatile
    private var paused = false

    // Track providers that have failed to skip other upstreams from the same provider
    private val failedProviders: MutableSet<String> = ConcurrentHashMap.newKeySet()

    init {
        fallbackUpstreams = allUpstreams.filter {
            it.getRole() == UpstreamsConfig.UpstreamRole.FALLBACK
        }.let {
            startFrom(it, pos)
        }.sortedWith(sort.comparator)
        standardWithFallback = emptyList<Upstream>()
            .plus(primaryUpstreams)
            .plus(secondaryUpstreams)
            .plus(fallbackUpstreams)

        if (Global.metricsExtended) {
            getMetrics(chain).let { monitoring ->
                monitoring.countPrimary.record(primaryUpstreams.size.toDouble())
                monitoring.countSecondary.record(secondaryUpstreams.size.toDouble())
                monitoring.countFallback.record(fallbackUpstreams.size.toDouble())
            }
        }
        internalMatcher = Selector.MultiMatcher(
            listOf(Selector.AvailabilityMatcher(), matcher),
        )
    }

    private fun getMetrics(chain: Chain): Monitoring {
        val existing = metrics[chain]
        return if (existing == null) {
            metricsSetup.withLock {
                val existingDoubleCheck = metrics[chain]
                if (existingDoubleCheck != null) {
                    existingDoubleCheck
                } else {
                    val created = Monitoring(chain)
                    metrics[chain] = created
                    created
                }
            }
        } else {
            existing
        }
    }

    override fun subscribe(subscriber: Subscriber<in Upstream>) {
        startRound()
        // one control signal asks for one upstream; the candidates are checked one by one until one fits,
        // and when the only ones left are short of a permit the request waits for the next free one
        control.asFlux()
            .concatMap { next() }
            .takeWhile { it.isPresent }
            .map { it.get() }
            // a resolved request stops at once, also in the middle of a wait
            .takeUntilOther(resolved.asMono())
            .doOnNext {
                upstreamsMatchesResponse = null
                counter.incrementAndGet()
            }
            .doFinally {
                wait.finish()
                if (Global.metricsExtended) {
                    metrics[chain]?.tried?.record(checked.get().toDouble())
                }
            }
            .doOnSubscribe {
                if (!started) {
                    // in addition to subscription the FilteredAPI should use request() method to prepare the control flow
                    log.warn("API Source subscribed before preparing a request")
                }
            }
            .subscribe(subscriber)
    }

    // an empty value ends the source
    private fun next(): Flux<Optional<Upstream>> = Flux.defer {
        while (cursor < round.size) {
            val up = round[cursor++]
            checked.incrementAndGet()
            if (accept(up)) {
                return@defer if (cursor < round.size || canWait()) {
                    Flux.just(Optional.of(up))
                } else {
                    // the last candidate and no wait to follow: the source ends with it, as it always did
                    Flux.just(Optional.of(up), Optional.empty())
                }
            }
        }
        val budget = if (rateLimited) wait.start() else null
        val reserved = budget?.let { reserve(it) }
        if (budget == null) {
            Flux.just(Optional.empty())
        } else if (reserved == null) {
            wait.giveUp()
            Flux.just(Optional.empty())
        } else {
            val (up, reservation) = reserved
            // given back once, unless the call is made with it
            val settled = AtomicBoolean(false)
            val drop = { if (settled.compareAndSet(false, true)) reservation.release() }
            Mono.delay(Duration.ofNanos(reservation.delayNanos), RateLimitWait.scheduler)
                .doOnNext { wait.woke() }
                .doOnCancel { wait.woke() }
                .flatMapMany {
                    startRound()
                    // it may have been paused or fallen behind during the wait
                    if (up.getGate()?.isOpen() != false && internalMatcher.matchesWithCause(up).matched()) {
                        settled.set(true)
                        triedUpstreams.add(up.getId())
                        if (reservation.limiters.isNotEmpty()) {
                            permits[up.getId()] = reservation.limiters
                        }
                        Flux.just(Optional.of(up))
                    } else {
                        drop()
                        next()
                    }
                }
                .doOnCancel { drop() }
        }
    }

    /**
     * Reserves the permits of the upstream whose next one is free first, within the time the request can still wait.
     */
    private fun reserve(budget: Long): Pair<Upstream, UpstreamRateLimiter.Reservation>? {
        val candidates = synchronized(waitFor) { waitFor.toList() }
            .sortedBy { UpstreamRateLimiter.nextFree(it) }
        for (up in candidates) {
            UpstreamRateLimiter.reserve(up, budget)?.let { return up to it }
        }
        return null
    }

    private fun canWait(): Boolean = rateLimited && wait.canWait()

    /**
     * Candidates for one round: primary, secondary, fallback, then the retries over all of them, which skip the
     * upstreams already tried until all were tried. A new round after a wait checks everything again but keeps
     * the upstreams called and the providers failed.
     */
    private fun startRound() {
        round = primaryUpstreams.sortedBy { it.getStatus().grpcId } +
            secondaryUpstreams.sortedBy { it.getStatus().grpcId } +
            fallbackUpstreams.sortedBy { it.getStatus().grpcId } +
            (0 until retries).flatMap { standardWithFallback.sortedBy { up -> up.getStatus().grpcId } }
        cursor = 0
        rateLimitedUpstreams.clear()
        waitFor.clear()
        rejectedUpstreams.clear()
        rateLimited = false
        paused = false
        if (upstreamsMatchesResponse != null) {
            upstreamsMatchesResponse = UpstreamsMatchesResponse()
        }
    }

    private fun accept(up: Upstream): Boolean {
        val upstreamId = up.getId()

        // Skip upstreams paused after a rate-limit or auth error, or out of their daily budget.
        // Only one the matcher accepts makes a null a guess: a paused upstream behind the requested block
        // (a key paused for hours has a stale head) couldn't have answered it either
        if (up.getGate()?.isOpen() == false) {
            if (internalMatcher.matchesWithCause(up).matched()) {
                paused = true
            }
            return false
        }

        // Skip upstream if its provider has already failed
        val provider = up.getLabels().firstOrNull()?.get("provider")
        if (provider != null && failedProviders.contains(provider)) {
            return false
        }

        // Already found without a permit in this round: skip silently
        if (rateLimitedUpstreams.contains(upstreamId)) {
            return false
        }

        // Skip an upstream already tried while there are still untried ones
        val alreadyTried = triedUpstreams.contains(upstreamId) || rejectedUpstreams.contains(upstreamId)
        val allUpstreamsTried = (triedUpstreams + rejectedUpstreams).size >= standardWithFallback.size
        if (alreadyTried && !allUpstreamsTried) {
            return false
        }

        val matchesResponse = internalMatcher.matchesWithCause(up)
        if (!matchesResponse.matched()) {
            rejectedUpstreams.add(upstreamId)
            processMatchesResponse(upstreamId, matchesResponse)
            return false
        }

        // Permits go last, only to an upstream that passed every other check
        if (!acquirePermits(up)) {
            rateLimitedUpstreams.add(upstreamId)
            // only an upstream never called is worth a wait: one that answered already would be called again
            // in every window, a retry costs more permits than it is worth when they are scarce
            if (upstreamId !in triedUpstreams) {
                rateLimited = true
                waitFor.add(up)
            }
            if (shouldLogRateLimit(upstreamId)) {
                log.debug("Upstream [$upstreamId] is rate-limited, skipping")
            }
            return false
        }

        triedUpstreams.add(upstreamId)
        return true
    }

    private fun acquirePermits(up: Upstream): Boolean {
        val taken = UpstreamRateLimiter.acquire(up) ?: return false
        if (taken.isNotEmpty()) {
            permits[up.getId()] = taken
        }
        return true
    }

    override fun skippedRateLimited(): Boolean = rateLimited

    override fun skippedPaused(): Boolean = paused

    override fun releasePermit(upstreamId: String) {
        permits.remove(upstreamId)?.forEach { it.release() }
    }

    private fun processMatchesResponse(upstreamId: String, matchesResponse: MatchesResponse) {
        upstreamsMatchesResponse?.run {
            if (!matchesResponse.matched()) {
                addUpstreamMatchesResponse(upstreamId, matchesResponse)
            }
        }
    }

    override fun resolve() {
        resolved.tryEmitEmpty()
        control.emitComplete(emitRetry())
    }

    override fun reportFailure(upstreamId: String) {
        allUpstreams.find { it.getId() == upstreamId }
            ?.getLabels()?.firstOrNull()?.get("provider")
            ?.let { failedProviders.add(it) }
    }

    override fun request(tries: Int) {
        started = true
        // TODO check the buffer size before submitting
        repeat(tries) {
            control.emitNext(true, emitRetry())
        }
    }

    override fun attempts(): AtomicInteger =
        counter

    override fun upstreamsMatchesResponse(): UpstreamsMatchesResponse? = upstreamsMatchesResponse

    override fun toString(): String {
        return "Filter API: ${allUpstreams.size} upstreams with $internalMatcher"
    }

    class Monitoring(chain: Chain) {
        val countPrimary: DistributionSummary = DistributionSummary.builder("$metricsCode.exist")
            .description("Count of available upstreams to select")
            .tags(listOf(Tag.of("chain", chain.chainCode), Tag.of("role", "primary")))
            .register(Metrics.globalRegistry)
        val countSecondary: DistributionSummary = DistributionSummary.builder("$metricsCode.exist")
            .description("Count of available upstreams to select")
            .tags(listOf(Tag.of("chain", chain.chainCode), Tag.of("role", "secondary")))
            .register(Metrics.globalRegistry)
        val countFallback: DistributionSummary = DistributionSummary.builder("$metricsCode.exist")
            .description("Count of available fallback upstreams to select")
            .tags(listOf(Tag.of("chain", chain.chainCode), Tag.of("role", "fallback")))
            .register(Metrics.globalRegistry)
        val tried: DistributionSummary = DistributionSummary.builder("$metricsCode.tried")
            .description("How many upstreams were checked")
            .tags(listOf(Tag.of("chain", chain.chainCode)))
            .register(Metrics.globalRegistry)
    }
}
