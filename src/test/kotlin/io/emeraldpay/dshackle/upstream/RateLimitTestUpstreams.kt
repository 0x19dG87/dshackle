package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.emeraldpay.dshackle.reader.ChainReader
import io.emeraldpay.dshackle.upstream.calls.DirectCallMethods
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import reactor.core.publisher.Mono
import java.util.concurrent.ConcurrentLinkedQueue

/**
 * Upstream mocks for the rate-limit tests: each one records the calls it gets.
 */
class RateLimitTestUpstreams {

    val calls = ConcurrentLinkedQueue<String>()

    class Knobs(
        @Volatile var status: UpstreamAvailability = UpstreamAvailability.OK,
        @Volatile var matches: Boolean = true,
        @Volatile var answer: (ChainRequest) -> Mono<ChainResponse> = { Mono.just(ChainResponse("\"0x1\"".toByteArray(), null)) },
    )

    fun upstream(
        id: String,
        role: UpstreamsConfig.UpstreamRole = UpstreamsConfig.UpstreamRole.PRIMARY,
        limiter: UpstreamRateLimiter? = null,
        syncLimiter: UpstreamRateLimiter? = null,
        laggingLimiter: UpstreamRateLimiter? = null,
        gate: UpstreamGate? = null,
        // a gate only on the call path, unseen by routing
        readerGate: UpstreamGate? = gate,
        provider: String? = null,
        knobs: Knobs = Knobs(),
        methods: List<String> = listOf("eth_call", "eth_getBlockByNumber", "eth_sendRawTransaction", "eth_getTransactionCount"),
    ): Upstream {
        val raw = object : ChainReader {
            override fun read(key: ChainRequest): Mono<ChainResponse> = Mono.defer {
                calls.add(id)
                knobs.answer(key)
            }
        }
        val reader = readerGate?.let { GatedReader(raw, it) } ?: raw
        val labels = provider?.let { listOf(UpstreamsConfig.Labels.fromMap(mapOf("provider" to it))) } ?: emptyList()
        return mock {
            on { getId() } doReturn id
            on { getChain() } doReturn Chain.ETHEREUM__MAINNET
            on { getRole() } doReturn role
            on { getStatus() } doAnswer { knobs.status }
            on { isAvailable() } doAnswer {
                knobs.status == UpstreamAvailability.OK ||
                    knobs.status == UpstreamAvailability.LAGGING ||
                    knobs.status == UpstreamAvailability.SYNCING
            }
            on { getLabels() } doReturn labels
            on { getRateLimiter() } doReturn limiter
            on { getSyncRateLimiter() } doReturn syncLimiter
            on { getLaggingRateLimiter() } doReturn laggingLimiter
            on { getGate() } doReturn gate
            on { getMethods() } doReturn DirectCallMethods(methods)
            on { getIngressReader() } doReturn reader
        }
    }

    /**
     * Rejects upstreams whose knobs say so, as a height check would.
     */
    class KnobMatcher(private val knobs: Map<String, Knobs>) : Selector.Matcher() {
        override fun matchesWithCause(up: Upstream): MatchesResponse =
            if (knobs[up.getId()]?.matches != false) MatchesResponse.Success else MatchesResponse.HeightResponse(100, 50)

        override fun describeInternal(): String = "knobs"
    }
}
