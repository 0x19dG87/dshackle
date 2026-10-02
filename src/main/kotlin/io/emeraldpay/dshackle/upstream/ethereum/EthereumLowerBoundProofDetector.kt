package io.emeraldpay.dshackle.upstream.ethereum

import io.emeraldpay.dshackle.Defaults
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.Upstream
import io.emeraldpay.dshackle.upstream.lowerbound.LowerBoundData
import io.emeraldpay.dshackle.upstream.lowerbound.LowerBoundType
import io.emeraldpay.dshackle.upstream.lowerbound.detector.RecursiveLowerBound
import io.emeraldpay.dshackle.upstream.lowerbound.toHex
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

class EthereumLowerBoundProofDetector(
    private val upstream: Upstream,
) : EthereumLowerBoundDetectorBase(upstream.getChain()) {
    companion object {
        private const val NO_PROOF_DATA = "distance to target block exceeds maximum proof window"

        val NO_PROOF_ERRORS = setOf(
            NO_PROOF_DATA,
            "requested block is too old",
            "block not found",
            "proofs are available only for the 'latest' block",
            "missing trie node",
            "cannot find EVM IAVL store",
            "old data not available due to pruning",
            "no historical RPC is available",
            "Method not found", // Monad error bc they don't have eth_getProofs
            "invalid block height", // hyperliquid
            "not supported",
            "state histories haven't been fully indexed yet",
            "historical state not available in path scheme yet",
            "required historical state unavailable",
            "evm module does not exist on height",
            "First available state is", // drpc polygon — node has limited proof window
            "state is not available", // opbnb / bsc — eth_getProof on pruned state
            "World state unavailable", // besu, linea-besu
            "Worldstate unavailable",
        )
    }

    private val recursiveLowerBound = RecursiveLowerBound(
        upstream,
        LowerBoundType.PROOF,
        NO_PROOF_ERRORS,
        lowerBounds,
        commonErrorPatterns.plus(
            setOf(
                Regex("block #\\d not found"),
                Regex("state at block #\\d is pruned"),
                Regex("historical state .+ is not available"),
            ),
        ),
    )

    override fun period(): Long {
        return 3
    }
    override fun internalDetectLowerBound(): Flux<LowerBoundData> {
        val latestProofRequest = ChainRequest(
            "eth_getProof",
            ListParams("0x0000000000000000000000000000000000000000", listOf<Any>(), "latest"),
        )
        return upstream.getIngressReader()
            .read(latestProofRequest)
            .timeout(Defaults.internalCallsTimeout)
            .onErrorResume { err ->
                if (NO_PROOF_ERRORS.any { err.message?.contains(it, true) ?: false }) {
                    log.warn("Upstream {} does not support eth_getProof, skipping proof lower bound detection", upstream.getId())
                    Mono.empty()
                } else {
                    Mono.error(err)
                }
            }
            .flatMapMany {
                recursiveLowerBound.recursiveDetectLowerBound { block ->
                    if (block == 0L) {
                        Mono.just(ChainResponse(ByteArray(0), null))
                    } else {
                        val request = ChainRequest(
                            "eth_getProof",
                            ListParams("0x0000000000000000000000000000000000000000", listOf<Any>(), block.toHex()),
                        )
                        upstream.getIngressReader()
                            .read(request)
                            .timeout(Defaults.internalCallsTimeout)
                            .doOnNext {
                                if (it.hasResult() && it.getResult().contentEquals("null".toByteArray())) {
                                    throw IllegalStateException(NO_PROOF_DATA)
                                }
                            }
                    }
                }.flatMap {
                    Flux.just(it, lowerBoundFrom(it, LowerBoundType.PROOF))
                }
            }
    }

    override fun types(): Set<LowerBoundType> {
        return setOf(LowerBoundType.PROOF)
    }
}
