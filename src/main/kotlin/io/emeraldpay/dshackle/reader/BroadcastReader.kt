package io.emeraldpay.dshackle.reader

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.emeraldpay.dshackle.quorum.BroadcastQuorum
import io.emeraldpay.dshackle.quorum.CallQuorum
import io.emeraldpay.dshackle.quorum.QuorumRequestReader
import io.emeraldpay.dshackle.upstream.ChainException
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.RateLimitWait
import io.emeraldpay.dshackle.upstream.Selector
import io.emeraldpay.dshackle.upstream.Upstream
import io.emeraldpay.dshackle.upstream.UpstreamGate
import io.emeraldpay.dshackle.upstream.UpstreamRateLimiter
import io.emeraldpay.dshackle.upstream.error.UpstreamErrorHandler
import io.emeraldpay.dshackle.upstream.ethereum.rpc.RpcException
import io.emeraldpay.dshackle.upstream.signature.ResponseSigner
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

class BroadcastReader(
    private val upstreams: List<Upstream>,
    matcher: Selector.Matcher,
    signer: ResponseSigner,
    private val quorum: CallQuorum,
) : RequestReader(signer) {
    private val errorHandler = UpstreamErrorHandler
    private val internalMatcher = Selector.MultiMatcher(
        listOf(Selector.AvailabilityMatcher(), matcher),
    )

    companion object {
        private val log = LoggerFactory.getLogger(BroadcastReader::class.java)
    }

    override fun attempts(): AtomicInteger {
        return AtomicInteger(1)
    }

    override fun read(key: ChainRequest): Mono<Result> {
        val available = upstreams.filter { internalMatcher.matches(it) }
        // fallback upstreams get the call only when the others couldn't take it
        val (fallback, main) = available.partition { it.getRole() == UpstreamsConfig.UpstreamRole.FALLBACK }
        val send = Send(key, groups(main, "main"), groups(fallback, "fallback"))

        // the responses are recorded once, in order, and replayed to the caller;
        // the caller gets the first success and the rest of the calls finish in background
        val responses = Flux.defer { send.round() }
            .map {
                record(key, it)
                quorum
            }.onErrorResume { err ->
                log.error("Broadcast error: ${err.message}")
                Mono.error(handleError(null, 0, emptyList()))
            }
            .takeUntilOther(send.stop.asMono())
            .doFinally { send.wait.finish() }
            .cache()
        responses.subscribe({}, {})

        return responses
            .filter { it.isResolved() }
            .next()
            .switchIfEmpty(Mono.defer { Mono.just(quorum) })
            // a client gone before anything was sent stops the waits too; once sent, the rest still goes out
            .doOnCancel {
                if (send.targets.get() == 0) {
                    send.stop.tryEmitEmpty()
                }
            }
            .flatMap {
                val upsData = quorum.getResolvedBy().mapNotNull { it.getUpstreamSettingsData() }
                if (quorum.isResolved()) {
                    val res = Result(
                        quorum.getResponse()!!.getResult(),
                        quorum.getSignature(),
                        send.targets.get(),
                        upsData,
                        null,
                        quorum.getResponse()!!.responseHeaders,
                    )
                    Mono.just(res)
                } else if (quorum.getError() == null && send.targets.get() == 0 && (send.rateLimited || send.paused)) {
                    // nothing was sent; the wording must not look like a provider rate limit or an EVM failure
                    val reason = if (send.rateLimited) QuorumRequestReader.BUSY else "upstreams are paused"
                    Mono.error(RpcException(1, "No response for method ${key.method}: $reason"))
                } else {
                    Mono.error(handleError(quorum.getError(), key.id, upsData))
                }
            }
    }

    /**
     * The sends of one request. Each provider (or upstream without a provider label) gets the call at most once.
     * A round sends to every provider that has an open key with a free permit; the providers short of a permit
     * get it in a later round, after a wait for the next window, also when the caller already has its answer.
     */
    private inner class Send(
        private val key: ChainRequest,
        private val main: Map<String, List<Upstream>>,
        private val fallback: Map<String, List<Upstream>>,
    ) {
        private val sent: MutableSet<String> = ConcurrentHashMap.newKeySet()
        val wait = RateLimitWait.Request(chain())
        val targets = AtomicInteger(0)
        val stop: Sinks.Empty<Void> = Sinks.empty()

        @Volatile
        var rateLimited = false

        @Volatile
        var paused = false

        fun round(): Flux<BroadcastResponse> = Flux.defer {
            rateLimited = false
            paused = false
            var wave = pick(main)
            if (wave.isEmpty() && !quorum.isResolved()) {
                wave = pick(fallback)
            }
            val calls = Flux.fromIterable(wave).flatMap { execute(key, it) }
            val next = Flux.defer {
                if (wave.isNotEmpty() && !quorum.isResolved()) {
                    // all of them failed: the next ones (or the fallback) go now
                    round()
                } else {
                    waitAndRound()
                }
            }
            Flux.concat(calls, next)
        }

        private fun waitAndRound(): Flux<BroadcastResponse> {
            val pending = if (quorum.isResolved()) {
                // only a transaction is still owed to the main providers short of a permit;
                // a read (as for the max nonce) has its answer and the rest would be thrown away
                quorum is BroadcastQuorum && main.keys.any { it !in sent }
            } else {
                true
            }
            val delay = if (rateLimited && pending) wait.next() else null
            return if (delay == null) {
                Flux.empty()
            } else {
                Mono.delay(delay, RateLimitWait.scheduler)
                    .doOnNext { wait.woke() }
                    .doOnCancel { wait.woke() }
                    .flatMapMany { round() }
            }
        }

        private fun pick(groups: Map<String, List<Upstream>>): List<Upstream> =
            groups.filterKeys { it !in sent }.mapNotNull { (group, keys) ->
                val open = keys.filter { it.getGate()?.isOpen() != false }
                if (open.isEmpty()) {
                    paused = true
                    return@mapNotNull null
                }
                // a random key with a free permit spreads the quota
                val picked = open.shuffled().firstOrNull { up ->
                    UpstreamRateLimiter.acquire(up)?.also { permits[up.getId()] = it } != null
                }
                if (picked == null) {
                    rateLimited = true
                } else {
                    sent.add(group)
                    targets.incrementAndGet()
                }
                picked
            }

        // permits taken for the calls, to give back when the gate refuses one
        val permits = ConcurrentHashMap<String, List<UpstreamRateLimiter>>()

        private fun chain() = (main.values + fallback.values).firstOrNull()?.firstOrNull()?.getChain() ?: Chain.UNSPECIFIED
    }

    private fun record(key: ChainRequest, response: BroadcastResponse) {
        if (response.jsonRpcResponse.hasResult()) {
            val sig = getSignature(key, response.jsonRpcResponse, response.upstream.getId())
            quorum.record(response.jsonRpcResponse, sig, response.upstream)
        } else {
            val upData = response.upstream.getUpstreamSettingsData()?.run { listOf(this) } ?: emptyList()
            val err = ChainException(ChainResponse.NumberId(key.id), response.jsonRpcResponse.error!!, upData)
            quorum.record(err, null, response.upstream)
        }
    }

    // several keys of one provider reach the same nodes, one of them is enough
    // upstreams without a provider label are each a target of their own
    private fun groups(upstreams: List<Upstream>, role: String): Map<String, List<Upstream>> =
        upstreams.withIndex().groupBy({ (i, up) -> provider(up)?.let { "provider:$it" } ?: "$role:$i" }, { it.value })

    private fun provider(upstream: Upstream): String? = upstream.getLabels().firstOrNull()?.get("provider")

    private fun Send.execute(
        key: ChainRequest,
        upstream: Upstream,
    ): Mono<BroadcastResponse> {
        val translatedMethod = upstream.getMethods().translateMethod(key.method)
        val translatedKey = if (translatedMethod != key.method) key.copy(method = translatedMethod) else key
        return upstream.getIngressReader()
            .read(translatedKey)
            .contextWrite { it.put(UpstreamGate.ROUTED, true) }
            .map { BroadcastResponse(it, upstream) }
            .onErrorResume {
                if (it is ChainException && it.error.code == UpstreamGate.CODE_GATE_CLOSED) {
                    permits.remove(upstream.getId())?.forEach { l -> l.release() }
                }
                errorHandler.handle(upstream, key, it.message)

                log.warn("Error during execution ${key.method} from upstream ${upstream.getId()} with message -  ${it.message}")
                Mono.just(
                    BroadcastResponse(ChainResponse(null, getError(key, it).error), upstream),
                )
            }
    }

    private class BroadcastResponse(
        val jsonRpcResponse: ChainResponse,
        val upstream: Upstream,
    )
}
