package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.quorum.AlwaysQuorum
import io.emeraldpay.dshackle.quorum.QuorumRequestReader
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono
import java.time.Duration

/**
 * A permit is taken only for an upstream that passed every other check, so a skipped upstream keeps it.
 */
class FilteredApisPermitTest {

    // these check a single round, without the wait for the next window
    @BeforeEach
    fun noWait() = RateLimitWait.configure(Duration.ZERO, null)

    @AfterEach
    fun resetWait() = RateLimitWait.reset()

    private val ups = RateLimitTestUpstreams()

    // a fixed instant keeps every call in the same one-second window
    private fun limiter(max: Int) = UpstreamRateLimiter(max) { 1_000_000L }

    private fun free(limiter: UpstreamRateLimiter): Int {
        var n = 0
        while (limiter.tryAcquire()) n++
        return n
    }

    private fun exhausted() = limiter(1).also { it.tryAcquire() }

    private fun emitted(apis: FilteredApis, requests: Int = 20): List<String> {
        apis.request(requests)
        return Flux.from(apis).map { it.getId() }.collectList().block(Duration.ofSeconds(5))!!
    }

    @Test
    fun `upstream rejected by the matcher keeps its permit`() {
        val knobs = RateLimitTestUpstreams.Knobs(matches = false)
        val l = limiter(5)
        val up = ups.upstream("a", limiter = l, knobs = knobs)
        val apis = FilteredApis(Chain.ETHEREUM__MAINNET, listOf(up), RateLimitTestUpstreams.KnobMatcher(mapOf("a" to knobs)), 0, 3)

        assertEquals(emptyList<String>(), emitted(apis))
        assertEquals(5, free(l))
    }

    @Test
    fun `retry rounds take no permit from an upstream already tried`() {
        val a = limiter(10)
        val apis = FilteredApis(
            Chain.ETHEREUM__MAINNET,
            listOf(ups.upstream("a", limiter = a), ups.upstream("b", limiter = exhausted())),
            Selector.empty,
            0,
            3,
        )

        assertEquals(listOf("a"), emitted(apis))
        assertEquals(9, free(a))
    }

    @Test
    fun `failed sync permit gives back nothing it did not take, failed general permit gives back the sync one`() {
        val sync = limiter(1)
        val general = exhausted()
        val knobs = RateLimitTestUpstreams.Knobs(status = UpstreamAvailability.SYNCING)
        val apis = FilteredApis(
            Chain.ETHEREUM__MAINNET,
            listOf(ups.upstream("a", limiter = general, syncLimiter = sync, knobs = knobs)),
            Selector.empty,
            0,
            3,
        )

        assertEquals(emptyList<String>(), emitted(apis))
        assertEquals(1, free(sync))
    }

    @Test
    fun `failed sync permit doesn't use the general permit`() {
        val general = limiter(5)
        val knobs = RateLimitTestUpstreams.Knobs(status = UpstreamAvailability.SYNCING)
        val apis = FilteredApis(
            Chain.ETHEREUM__MAINNET,
            listOf(ups.upstream("a", limiter = general, syncLimiter = exhausted(), knobs = knobs)),
            Selector.empty,
            0,
            3,
        )

        assertEquals(emptyList<String>(), emitted(apis))
        assertEquals(5, free(general))
    }

    @Test
    fun `lagging permit is taken only from a lagging upstream`() {
        val lagging = limiter(1)
        val general = limiter(5)
        val knobs = RateLimitTestUpstreams.Knobs(status = UpstreamAvailability.OK)
        val apis = FilteredApis(
            Chain.ETHEREUM__MAINNET,
            listOf(ups.upstream("a", limiter = general, laggingLimiter = lagging, knobs = knobs)),
            Selector.empty,
            0,
            0,
        )

        assertEquals(listOf("a"), emitted(apis, 1))
        assertEquals(1, free(lagging))
        assertEquals(4, free(general))
    }

    @Test
    fun `released permit can be used again`() {
        val l = limiter(1)
        val apis = FilteredApis(Chain.ETHEREUM__MAINNET, listOf(ups.upstream("a", limiter = l)), Selector.empty, 0, 0)

        assertEquals(listOf("a"), emitted(apis, 1))
        apis.releasePermit("a")
        assertTrue(l.tryAcquire())
        assertFalse(l.tryAcquire())
    }

    @Test
    fun `limiter gives back only a permit of the current window`() {
        var now = 1_000_000L
        val l = UpstreamRateLimiter(1) { now }
        assertTrue(l.tryAcquire())
        now += 1_000
        l.release()
        assertTrue(l.tryAcquire())
        assertFalse(l.tryAcquire())
    }

    @Test
    fun `call skipped as not callable gives its permit back`() {
        val a = limiter(1)
        val b = limiter(1)
        val apis = FilteredApis(
            Chain.ETHEREUM__MAINNET,
            listOf(ups.upstream("a", limiter = a, methods = listOf("eth_other")), ups.upstream("b", limiter = b)),
            Selector.empty,
            0,
            0,
        )
        val result = QuorumRequestReader(apis, AlwaysQuorum())
            .read(ChainRequest("eth_call", ListParams()))
            .block(Duration.ofSeconds(5))

        assertTrue(result != null)
        assertEquals(listOf("b"), ups.calls.toList())
        assertEquals(1, free(a))
        assertEquals(0, free(b))
    }

    @Test
    fun `call refused by the gate gives its permit back`() {
        val a = limiter(1)
        // the gate closes after the upstream was selected: routing sees no gate, the call meets a closed one
        val gate = UpstreamGate("a", null, null)
        gate.onHttpStatus(429, "60")
        val apis = FilteredApis(Chain.ETHEREUM__MAINNET, listOf(ups.upstream("a", limiter = a, readerGate = gate)), Selector.empty, 0, 0)

        QuorumRequestReader(apis, AlwaysQuorum())
            .read(ChainRequest("eth_call", ListParams()))
            .onErrorResume { Mono.empty() }
            .block(Duration.ofSeconds(5))

        assertEquals(emptyList<String>(), ups.calls.toList())
        assertEquals(1, free(a))
    }
}
