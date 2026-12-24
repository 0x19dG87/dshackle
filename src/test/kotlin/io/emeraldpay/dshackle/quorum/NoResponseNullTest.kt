package io.emeraldpay.dshackle.quorum

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.Global
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.FilteredApis
import io.emeraldpay.dshackle.upstream.RateLimitTestUpstreams
import io.emeraldpay.dshackle.upstream.RateLimitWait
import io.emeraldpay.dshackle.upstream.UpstreamGate
import io.emeraldpay.dshackle.upstream.UpstreamRateLimiter
import io.emeraldpay.dshackle.upstream.ethereum.rpc.RpcException
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Duration

/**
 * The synthetic null for "all upstreams are behind" is given only when every upstream was really checked.
 */
class NoResponseNullTest {

    // these check a single round, without the wait for the next window
    @BeforeEach
    fun noWait() = RateLimitWait.configure(Duration.ZERO, null)

    @AfterEach
    fun resetWait() = RateLimitWait.reset()

    private val ups = RateLimitTestUpstreams()
    private val request = ChainRequest("eth_getBlockByNumber", ListParams("0x64", false))

    private val behindKnobs = RateLimitTestUpstreams.Knobs(matches = false)
    private val matcher = RateLimitTestUpstreams.KnobMatcher(mapOf("behind" to behindKnobs, "paused-behind" to behindKnobs))

    private fun exhausted() = UpstreamRateLimiter(1) { 1_000_000L }.also { it.tryAcquire() }

    private fun read(vararg upstreams: io.emeraldpay.dshackle.upstream.Upstream): Result<ByteArray> {
        val apis = FilteredApis(Chain.ETHEREUM__MAINNET, upstreams.toList(), matcher, 0, 3)
        return runCatching {
            QuorumRequestReader(apis, AlwaysQuorum()).read(request).block(Duration.ofSeconds(5))!!.value
        }
    }

    @Test
    fun `null when the only upstream is behind`() {
        val res = read(ups.upstream("behind", knobs = behindKnobs))
        assertArrayEquals(Global.nullValue, res.getOrThrow())
    }

    @Test
    fun `error, not null, when an up-to-date upstream was rate limited`() {
        val res = read(ups.upstream("behind", knobs = behindKnobs), ups.upstream("full", limiter = exhausted()))

        val err = res.exceptionOrNull()
        assertTrue(err is RpcException, "expected an error, got $res")
        assertEquals("No response for method eth_getBlockByNumber: all upstreams busy, retry later", (err as RpcException).rpcMessage)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `error, not null, when an up-to-date upstream was paused`() {
        val gate = UpstreamGate("paused", null, null)
        gate.onHttpStatus(429, "60")
        val res = read(ups.upstream("behind", knobs = behindKnobs), ups.upstream("paused", gate = gate))

        val err = res.exceptionOrNull()
        assertTrue(err is RpcException, "expected an error, got $res")
        assertEquals("No response for method eth_getBlockByNumber: upstreams are paused", (err as RpcException).rpcMessage)
    }

    @Test
    fun `null when the paused upstream is behind the block too`() {
        // a key paused for hours after 401/403: its head is stale, it couldn't have the block either
        val gate = UpstreamGate("paused-behind", null, null)
        gate.onHttpStatus(401, null)
        val res = read(ups.upstream("behind", knobs = behindKnobs), ups.upstream("paused-behind", gate = gate, knobs = behindKnobs))

        assertArrayEquals(Global.nullValue, res.getOrThrow())
        assertTrue(ups.calls.isEmpty())
    }
}
