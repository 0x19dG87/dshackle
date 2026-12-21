package io.emeraldpay.dshackle.reader

import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.emeraldpay.dshackle.quorum.CallQuorum
import io.emeraldpay.dshackle.upstream.ChainException
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.Selector
import io.emeraldpay.dshackle.upstream.Upstream
import io.emeraldpay.dshackle.upstream.UpstreamGate
import io.emeraldpay.dshackle.upstream.error.UpstreamErrorHandler
import io.emeraldpay.dshackle.upstream.signature.ResponseSigner
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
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
        val waves = listOf(onePerProvider(main), onePerProvider(fallback)).filter { it.isNotEmpty() }
        val targets = waves.sumOf { it.size }

        // the responses are recorded once, in order, and replayed to the caller;
        // the caller gets the first success and the rest of the calls finish in background
        val responses = Flux.concat(
            waves.map { wave ->
                Flux.defer {
                    if (quorum.isResolved()) Flux.empty() else Flux.fromIterable(wave).flatMap { execute(key, it) }
                }
            },
        ).map {
            record(key, it)
            quorum
        }.onErrorResume { err ->
            log.error("Broadcast error: ${err.message}")
            Mono.error(handleError(null, 0, emptyList()))
        }.cache()
        responses.subscribe({}, {})

        return responses
            .filter { it.isResolved() }
            .next()
            .switchIfEmpty(Mono.defer { Mono.just(quorum) })
            .flatMap {
                val upsData = quorum.getResolvedBy().mapNotNull { it.getUpstreamSettingsData() }
                if (quorum.isResolved()) {
                    val res = Result(
                        quorum.getResponse()!!.getResult(),
                        quorum.getSignature(),
                        targets,
                        upsData,
                        null,
                        quorum.getResponse()!!.responseHeaders,
                    )
                    Mono.just(res)
                } else {
                    Mono.error(handleError(quorum.getError(), key.id, upsData))
                }
            }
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

    // several keys of one provider reach the same nodes, one of them is enough; a random one spreads the quota
    private fun onePerProvider(upstreams: List<Upstream>): List<Upstream> {
        val (labeled, unlabeled) = upstreams.partition { provider(it) != null }
        return unlabeled + labeled.groupBy { provider(it) }.values.map { keys ->
            keys.filter { it.getGate()?.isOpen() != false }.randomOrNull() ?: keys.random()
        }
    }

    private fun provider(upstream: Upstream): String? = upstream.getLabels().firstOrNull()?.get("provider")

    private fun execute(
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
