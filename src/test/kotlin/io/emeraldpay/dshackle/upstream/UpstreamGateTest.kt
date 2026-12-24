package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.reader.ChainReader
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

class UpstreamGateTest {

    private class TestClock(var now: Instant = Instant.parse("2026-01-01T12:00:00Z")) : Clock() {
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId?): Clock = this
        override fun instant(): Instant = now
        fun advance(d: Duration) {
            now = now.plus(d)
        }
    }

    private val rateLimited = ChainCallError(-32000, "Too Many Requests: rate limit exceeded")

    @Test
    fun `internal calls take a rate permit, routed calls don't`() {
        RateLimitWait.configure(java.time.Duration.ZERO, null)
        try {
            val gate = UpstreamGate("up", UpstreamRateLimiter(2) { 0L }, null, TestClock())

            // a second's budget, then up to a second ahead of the even rate
            repeat(4) { assertNull(gate.acquire(routed = false), "call $it") }
            assertNotNull(gate.acquire(routed = false))
            assertNull(gate.acquire(routed = true))
        } finally {
            RateLimitWait.reset()
        }
    }

    @Test
    fun `internal calls get a permit while requests wait for reserved ones`() {
        val limiter = UpstreamRateLimiter(10) { 0L }
        val gate = UpstreamGate("up", limiter, null, TestClock())
        // a second's budget used and the 5s the waiting requests may reserve
        repeat(60) { limiter.reserve(Long.MAX_VALUE) }

        assertNull(gate.acquire(routed = false))
    }

    @Test
    fun `retry-after pauses the upstream for its time and the trial success opens it`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, null, clock)

        gate.onHttpStatus(429, "5")
        assertFalse(gate.isOpen())
        assertNotNull(gate.acquire(routed = true))

        clock.advance(Duration.ofSeconds(5))
        assertTrue(gate.isOpen())
        assertNull(gate.acquire(routed = true))
        // only one trial at a time
        assertFalse(gate.isOpen())
        assertNotNull(gate.acquire(routed = true))

        gate.onSuccess()
        assertTrue(gate.isOpen())
        assertFalse(gate.isPaused())
    }

    @Test
    fun `failed trial doubles the pause`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, null, clock)

        gate.onError(rateLimited)
        clock.advance(Duration.ofSeconds(5))
        assertNull(gate.acquire(routed = true))
        gate.onError(rateLimited)

        clock.advance(Duration.ofSeconds(9))
        assertFalse(gate.isOpen())
        clock.advance(Duration.ofSeconds(1))
        assertTrue(gate.isOpen())
    }

    @Test
    fun `errors of calls in flight don't stack the pause`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, null, clock)

        gate.onError(rateLimited)
        gate.onError(rateLimited)
        gate.onError(rateLimited)

        clock.advance(Duration.ofSeconds(5))
        assertTrue(gate.isOpen())
    }

    @Test
    fun `success of a call sent before the pause doesn't open it`() {
        val gate = UpstreamGate("up", null, null, TestClock())

        gate.onError(rateLimited)
        gate.onSuccess()

        assertTrue(gate.isPaused())
    }

    @Test
    fun `auth error pauses for 10 minutes`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, null, clock)

        gate.onHttpStatus(401, null)
        clock.advance(Duration.ofMinutes(9))
        assertFalse(gate.isOpen())
        clock.advance(Duration.ofMinutes(1))
        assertTrue(gate.isOpen())
    }

    @Test
    fun `auth error after rate limits starts its own backoff`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, null, clock)

        repeat(3) {
            gate.onError(rateLimited)
            clock.advance(Duration.ofMinutes(10))
            assertNull(gate.acquire(routed = true))
        }
        gate.onHttpStatus(401, null)

        clock.advance(Duration.ofMinutes(10))
        assertTrue(gate.isOpen())
    }

    @Test
    fun `classifies errors`() {
        assertEquals(UpstreamGate.Kind.RATE_LIMIT, UpstreamGate.classify(ChainCallError(-32005, "daily request limit reached")))
        assertEquals(UpstreamGate.Kind.AUTH, UpstreamGate.classify(ChainCallError(-32000, "Invalid API key")))
        assertNull(UpstreamGate.classify(ChainCallError(3, "execution reverted")))
        assertNull(UpstreamGate.classify(ChainCallError(-32005, "query returned more than 10000 results, block range limit")))
    }

    @Test
    fun `internal calls stop at the background share of the daily limit`() {
        val clock = TestClock()
        val gate = UpstreamGate("up", null, 10, clock)

        repeat(8) { assertNull(gate.acquire(routed = false)) }
        assertNotNull(gate.acquire(routed = false))
        assertNull(gate.acquire(routed = true))
        assertNull(gate.acquire(routed = true))
        assertNotNull(gate.acquire(routed = true))
        assertFalse(gate.isOpen())

        clock.advance(Duration.ofDays(1))
        assertTrue(gate.isOpen())
        assertNull(gate.acquire(routed = false))
    }

    @Test
    fun `provider is paused when 3 keys are rate limited together`() {
        val clock = TestClock()
        val group = ProviderCooldown("p", clock)
        val gates = (1..5).map { UpstreamGate("up$it", null, null, clock, group) }

        gates[0].onHttpStatus(429, null)
        gates[1].onHttpStatus(429, null)
        assertTrue(gates[4].isOpen())

        gates[2].onHttpStatus(429, null)
        assertTrue(group.isPaused())
        assertFalse(gates[4].isOpen())
        assertNotNull(gates[4].acquire(routed = true))

        clock.advance(Duration.ofSeconds(5))
        assertTrue(gates[4].isOpen())
        assertNull(gates[4].acquire(routed = true))
        gates[4].onSuccess()
        assertFalse(group.isPaused())
    }

    @Test
    fun `provider is not paused by limits spread over time or by auth errors`() {
        val clock = TestClock()
        val group = ProviderCooldown("p", clock)
        val gates = (1..5).map { UpstreamGate("up$it", null, null, clock, group) }

        gates[0].onHttpStatus(429, null)
        clock.advance(Duration.ofSeconds(11))
        gates[1].onHttpStatus(429, null)
        gates[2].onHttpStatus(401, null)
        gates[3].onHttpStatus(403, null)

        assertFalse(group.isPaused())
        assertTrue(gates[4].isOpen())
    }

    @Test
    fun `provider with fewer keys than the threshold is paused when all of them are limited`() {
        val clock = TestClock()
        val group = ProviderCooldown("p", clock)
        val gates = (1..2).map { UpstreamGate("up$it", null, null, clock, group) }

        gates[0].onHttpStatus(429, null)
        assertFalse(group.isPaused())
        gates[1].onHttpStatus(429, null)
        assertTrue(group.isPaused())
    }

    @Test
    fun `gated reader sends no call while paused`() {
        var calls = 0
        val delegate = object : ChainReader {
            override fun read(key: ChainRequest): Mono<ChainResponse> {
                calls++
                return Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
            }
        }
        val gate = UpstreamGate("up", null, null, TestClock())
        val reader = GatedReader(delegate, gate)
        val request = ChainRequest("eth_chainId", ListParams())

        gate.onHttpStatus(429, "60")

        StepVerifier.create(reader.read(request))
            .expectErrorMatches { it is ChainException && it.error.code == UpstreamGate.CODE_GATE_CLOSED }
            .verify(Duration.ofSeconds(1))
        assertEquals(0, calls)
    }

    @Test
    fun `gated reader marks routed calls from context`() {
        val gate = UpstreamGate("up", UpstreamRateLimiter(1), null, TestClock())
        val delegate = object : ChainReader {
            override fun read(key: ChainRequest): Mono<ChainResponse> = Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
        }
        val reader = GatedReader(delegate, gate)
        val request = ChainRequest("eth_chainId", ListParams())

        assertNull(gate.acquire(routed = false))
        StepVerifier.create(reader.read(request).contextWrite { it.put(UpstreamGate.ROUTED, true) })
            .expectNextCount(1)
            .verifyComplete()
    }

    @Test
    fun `error of a method probe doesn't pause the upstream`() {
        val gate = UpstreamGate("up", null, null, TestClock())
        val forbidden = object : ChainReader {
            override fun read(key: ChainRequest): Mono<ChainResponse> =
                Mono.error(io.emeraldpay.dshackle.upstream.ChainException(1, "forbidden"))
        }
        val reader = GatedReader(forbidden, gate)

        StepVerifier.create(reader.read(ChainRequest("trace_callMany", ListParams())).contextWrite { it.put(UpstreamGate.PROBE, true) })
            .expectError()
            .verify()
        assertTrue(gate.isOpen())

        StepVerifier.create(reader.read(ChainRequest("eth_blockNumber", ListParams())))
            .expectError()
            .verify()
        assertFalse(gate.isOpen())
    }
}
