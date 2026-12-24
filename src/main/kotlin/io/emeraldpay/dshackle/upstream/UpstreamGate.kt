package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.reader.ChainReader
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import java.time.Clock
import java.time.Duration
import java.time.LocalDate
import java.time.ZoneOffset
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * The only way out to an upstream: every call, routed or internal (head, validators, detectors), passes it.
 * - per-second rate: routed calls already took a permit in FilteredApis, internal ones take it here
 * - daily budget: internal calls stop at [BACKGROUND_SHARE] of it, the rest is kept for routed calls
 * - cooldown: after a rate-limit or auth error no call goes out until the pause ends, then a single
 *   real call is let through as a trial; success clears the pause, failure doubles it
 */
class UpstreamGate(
    private val upstreamId: String,
    private val rateLimiter: UpstreamRateLimiter?,
    private val dailyLimit: Long?,
    private val clock: Clock = Clock.systemUTC(),
    // shared by the keys of one provider that throttles them together, e.g. by IP
    private val group: ProviderCooldown? = null,
) {
    init {
        group?.join(upstreamId)
    }

    companion object {
        private val log = LoggerFactory.getLogger(UpstreamGate::class.java)

        const val ROUTED = "dshackle.gate.routed"

        // a call that probes whether the upstream supports a method: providers refuse an unpaid method with
        // 401/403, which says nothing about the key, so its errors don't pause the upstream
        const val PROBE = "dshackle.gate.probe"
        const val CODE_GATE_CLOSED = -32090

        private val INTERNAL_AHEAD_NANOS = java.util.concurrent.TimeUnit.SECONDS.toNanos(1)
        const val BACKGROUND_SHARE = 0.8

        private val RATE_LIMIT_BASE = Duration.ofSeconds(5)
        private val RATE_LIMIT_MAX = Duration.ofMinutes(10)
        private val AUTH_BASE = Duration.ofMinutes(10)
        private val AUTH_MAX = Duration.ofHours(1)

        private val rateLimitMessage = Regex(
            "rate.?limit|rate exceeded|too many requests|quota|daily (request )?limit|request limit|credits? (limit|exhausted|exceeded)|capacity exceeded|compute units",
            RegexOption.IGNORE_CASE,
        )
        private val authMessage = Regex(
            "unauthori[sz]ed|invalid api.?key|api.?key (is )?(invalid|disabled|not found|missing)|access denied|forbidden",
            RegexOption.IGNORE_CASE,
        )

        fun classify(error: ChainCallError): Kind? =
            when {
                error.code == CODE_GATE_CLOSED -> null
                error.code == -32099 || authMessage.containsMatchIn(error.message) -> Kind.AUTH
                error.code == -32029 || rateLimitMessage.containsMatchIn(error.message) -> Kind.RATE_LIMIT
                else -> null
            }
    }

    enum class Kind { RATE_LIMIT, AUTH }

    private val pauseUntil = AtomicLong(0)
    private val pauseKind = AtomicReference<Kind?>(null)
    private val failures = AtomicInteger(0)
    private val trialInFlight = AtomicBoolean(false)

    private val day = AtomicReference(LocalDate.now(clock.withZone(ZoneOffset.UTC)))
    private val usedToday = AtomicLong(0)

    /**
     * Non-consuming check for routing: false when the upstream is paused or out of its daily budget.
     */
    fun isOpen(): Boolean {
        if (group?.isPaused() == true) {
            return false
        }
        val until = pauseUntil.get()
        if (until != 0L && (clock.millis() < until || trialInFlight.get())) {
            return false
        }
        return dailyLimit == null || used() < dailyLimit
    }

    fun isPaused(): Boolean = pauseUntil.get() != 0L

    /**
     * @return null if the call may go out, or the reason it may not
     */
    fun acquire(routed: Boolean): String? {
        if (group?.isPaused() == true) {
            return "provider ${group.name} paused"
        }
        val until = pauseUntil.get()
        if (until != 0L) {
            if (clock.millis() < until) {
                return "paused after ${pauseKind.get()} error"
            }
            if (!trialInFlight.compareAndSet(false, true)) {
                return "paused after ${pauseKind.get()} error, trial call in flight"
            }
        }
        // an internal call goes ahead of the permits reserved by waiting requests, so they can't starve
        // the head polling and validation; it's refused only past them, when internal calls alone exceed the rate
        if (!routed && rateLimiter != null && rateLimiter.reserve(RateLimitWait.limit.toNanos() + INTERNAL_AHEAD_NANOS) == null) {
            releaseTrial(until)
            return "rate limit reached"
        }
        if (dailyLimit != null) {
            val limit = if (routed) dailyLimit else (dailyLimit * BACKGROUND_SHARE).toLong()
            if (used() >= limit) {
                releaseTrial(until)
                return "daily limit reached"
            }
            usedToday.incrementAndGet()
        }
        return null
    }

    fun onSuccess() {
        group?.onSuccess()
        if (pauseUntil.get() == 0L) {
            failures.set(0)
            return
        }
        // a call sent before the pause can't end it, only the trial can
        if (trialInFlight.compareAndSet(true, false)) {
            log.info("Upstream {} is back after {} pause", upstreamId, pauseKind.get())
            pauseUntil.set(0)
            pauseKind.set(null)
            failures.set(0)
        }
    }

    // timeouts and connection errors say nothing about limits: the next call becomes the trial
    fun onOtherError() {
        trialInFlight.set(false)
    }

    fun onError(error: ChainCallError) {
        val kind = classify(error)
        if (kind == null) {
            if (error.code == -32005) {
                // dshackle's own wrap of a timeout or connection error
                onOtherError()
            } else {
                // the upstream answered, so a trial is over even if the answer is an error
                onSuccess()
            }
            return
        }
        pause(kind, null, error.message)
    }

    fun onHttpStatus(status: Int, retryAfter: String?) {
        when (status) {
            429, 402 -> pause(Kind.RATE_LIMIT, parseRetryAfter(retryAfter), "HTTP $status")
            401, 403 -> pause(Kind.AUTH, null, "HTTP $status")
        }
    }

    private fun pause(kind: Kind, retryAfter: Duration?, reason: String) {
        // calls already in flight come back with the same error, don't stack them
        if (clock.millis() < pauseUntil.get() && pauseKind.get() == kind) {
            return
        }
        // a new kind of error starts its own backoff
        if (pauseKind.get() != kind) {
            failures.set(0)
        }
        val n = failures.getAndIncrement().coerceAtMost(16)
        val (base, max) = if (kind == Kind.AUTH) AUTH_BASE to AUTH_MAX else RATE_LIMIT_BASE to RATE_LIMIT_MAX
        val backoff = retryAfter ?: base.multipliedBy(1L shl n).coerceAtMost(max)
        pauseUntil.set(clock.millis() + backoff.toMillis())
        pauseKind.set(kind)
        trialInFlight.set(false)
        log.warn("Upstream {} paused for {}s after {} error: {}", upstreamId, backoff.seconds, kind, reason)
        if (kind == Kind.RATE_LIMIT) {
            group?.report(upstreamId, retryAfter)
        }
    }

    private fun releaseTrial(until: Long) {
        if (until != 0L) {
            trialInFlight.set(false)
        }
    }

    private fun used(): Long {
        val today = LocalDate.now(clock.withZone(ZoneOffset.UTC))
        val current = day.get()
        if (today != current && day.compareAndSet(current, today)) {
            usedToday.set(0)
        }
        return usedToday.get()
    }

    private fun parseRetryAfter(value: String?): Duration? =
        value?.trim()?.toLongOrNull()?.takeIf { it > 0 }?.let { Duration.ofSeconds(it) }

    fun refused(key: ChainRequest, reason: String): Mono<ChainResponse> =
        Mono.error(
            ChainException(
                ChainResponse.NumberId(key.id),
                ChainCallError(CODE_GATE_CLOSED, "Upstream $upstreamId call not sent: $reason"),
                writableStackTrace = false,
            ),
        )
}

/**
 * Pauses all keys of a provider when several of them are rate limited at about the same time:
 * the provider then limits them together (by IP or account), and other keys would fail the same way.
 */
class ProviderCooldown(
    val name: String,
    private val clock: Clock = Clock.systemUTC(),
) {
    companion object {
        private val log = LoggerFactory.getLogger(ProviderCooldown::class.java)
        private val groups = ConcurrentHashMap<String, ProviderCooldown>()

        private val WINDOW = Duration.ofSeconds(10)
        private const val THRESHOLD = 3
        private val BASE = Duration.ofSeconds(5)
        private val MAX = Duration.ofMinutes(10)

        fun get(name: String): ProviderCooldown = groups.computeIfAbsent(name) { ProviderCooldown(it) }
    }

    private val members = ConcurrentHashMap.newKeySet<String>()
    private val hits = ConcurrentHashMap<String, Long>()
    private val pauseUntil = AtomicLong(0)
    private val failures = AtomicInteger(0)

    fun join(upstreamId: String) {
        members.add(upstreamId)
    }

    fun isPaused(): Boolean = clock.millis() < pauseUntil.get()

    fun report(upstreamId: String, retryAfter: Duration?) {
        if (isPaused()) {
            return
        }
        val now = clock.millis()
        hits[upstreamId] = now
        hits.entries.removeIf { now - it.value > WINDOW.toMillis() }
        if (hits.size < minOf(THRESHOLD, members.size.coerceAtLeast(1))) {
            return
        }
        hits.clear()
        val n = failures.getAndIncrement().coerceAtMost(16)
        val backoff = retryAfter ?: BASE.multipliedBy(1L shl n).coerceAtMost(MAX)
        pauseUntil.set(now + backoff.toMillis())
        log.warn("Provider {} paused for {}s: {} keys rate limited within {}s", name, backoff.seconds, THRESHOLD, WINDOW.seconds)
    }

    fun onSuccess() {
        if (pauseUntil.get() != 0L && !isPaused()) {
            pauseUntil.set(0)
            failures.set(0)
            log.info("Provider {} is back after pause", name)
        }
    }
}

class GatedReader(
    private val delegate: ChainReader,
    private val gate: UpstreamGate,
) : ChainReader {

    override fun read(key: ChainRequest): Mono<ChainResponse> =
        Mono.deferContextual { ctx ->
            val reason = gate.acquire(ctx.hasKey(UpstreamGate.ROUTED))
            if (reason != null) {
                gate.refused(key, reason)
            } else {
                val probe = ctx.hasKey(UpstreamGate.PROBE)
                delegate.read(key)
                    .doOnNext { gate.onSuccess() }
                    .doOnError { err ->
                        if (probe) {
                            // the method's error, not the key's
                        } else if (err is ChainException) {
                            gate.onError(err.error)
                        } else {
                            gate.onOtherError()
                        }
                    }
            }
        }
}
