package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.UpstreamsConfig.UpstreamRole
import io.emeraldpay.dshackle.quorum.AlwaysQuorum
import io.emeraldpay.dshackle.quorum.CallQuorum
import io.emeraldpay.dshackle.quorum.NotNullQuorum
import io.emeraldpay.dshackle.quorum.QuorumRequestReader
import io.emeraldpay.dshackle.reader.RequestReader
import io.emeraldpay.dshackle.upstream.ethereum.rpc.RpcException
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import reactor.core.Disposable
import reactor.core.publisher.Mono
import reactor.test.scheduler.VirtualTimeScheduler
import java.time.Clock
import java.time.Duration
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

class RateLimitWaitTest {

    private val ups = RateLimitTestUpstreams()
    private val vts = VirtualTimeScheduler.create()
    private val chain = Chain.ETHEREUM__MAINNET
    private val request = ChainRequest("eth_call", ListParams())

    private val clock = object : Clock() {
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId?): Clock = this
        override fun instant(): Instant = Instant.ofEpochMilli(vts.now(TimeUnit.MILLISECONDS))
    }

    @BeforeEach
    fun setup() {
        RateLimitWait.configure(Duration.ofSeconds(5), null)
        RateLimitWait.scheduler = vts
        RateLimitWait.wallClock = { vts.now(TimeUnit.MILLISECONDS) }
        RateLimitWait.monotonicNanos = { vts.now(TimeUnit.NANOSECONDS) }
        RateLimitWait.jitter = { 50 }
        // start in the middle of a window
        vts.advanceTimeBy(Duration.ofMillis(10_400))
    }

    private val outcomes = ArrayList<Outcome>()

    @AfterEach
    fun reset() {
        outcomes.forEach { it.disposable.dispose() }
        assertEquals(0, RateLimitWait.waiting(chain), "a wait was left counted")
        RateLimitWait.reset()
    }

    private fun limiter(max: Int) = UpstreamRateLimiter(max) { vts.now(TimeUnit.MILLISECONDS) }

    private fun full(max: Int = 1) = limiter(max).also { l -> repeat(max) { l.tryAcquire() } }

    private fun gate(id: String, dailyLimit: Long? = null) = UpstreamGate(id, null, dailyLimit, clock)

    private class Outcome {
        val value = AtomicReference<RequestReader.Result?>()
        val error = AtomicReference<Throwable?>()
        val doneAt = AtomicReference<Long?>()
        lateinit var disposable: Disposable
        val done get() = doneAt.get() != null
    }

    private fun read(vararg upstreams: Upstream, quorum: CallQuorum = AlwaysQuorum(), matcher: Selector.Matcher = Selector.empty): Outcome {
        val apis = FilteredApis(chain, upstreams.toList(), matcher, 0, 3)
        val o = Outcome()
        val now = { vts.now(TimeUnit.MILLISECONDS) }
        o.disposable = QuorumRequestReader(apis, quorum).read(request).subscribe(
            { o.value.set(it); o.doneAt.set(now()) },
            { o.error.set(it); o.doneAt.set(now()) },
            { o.doneAt.compareAndSet(null, now()) },
        )
        outcomes.add(o)
        return o
    }

    private val start get() = 10_400L

    private fun advance(ms: Long) = vts.advanceTimeBy(Duration.ofMillis(ms))

    private fun busy(o: Outcome) {
        val err = o.error.get()
        assertTrue(err is RpcException, "expected busy error, got ${o.value.get()} / $err")
        assertEquals("No response for method eth_call: all upstreams busy, retry later", (err as RpcException).rpcMessage)
    }

    @Test
    fun `free permit is used at once`() {
        val o = read(ups.upstream("a", limiter = full()), ups.upstream("b", limiter = limiter(1)))
        assertEquals(start, o.doneAt.get())
        assertEquals(listOf("b"), ups.calls.toList())
    }

    @Test
    fun `free fallback is used at once`() {
        val o = read(
            ups.upstream("p", limiter = full()),
            ups.upstream("s", UpstreamRole.SECONDARY, limiter = full()),
            ups.upstream("f", UpstreamRole.FALLBACK, limiter = limiter(1)),
        )
        assertEquals(start, o.doneAt.get())
        assertEquals(listOf("f"), ups.calls.toList())
    }

    @Test
    fun `all full waits for the next window`() {
        val o = read(ups.upstream("a", limiter = full()), ups.upstream("b", limiter = full()))
        assertTrue(!o.done)
        assertEquals(1, RateLimitWait.waiting(chain))

        advance(1_000)
        o
        // next window at 11_000, plus 50ms jitter
        assertEquals(11_050L, o.doneAt.get())
        assertTrue(o.value.get() != null)
        assertEquals(1, ups.calls.size)
        assertEquals(0, RateLimitWait.waiting(chain))
    }

    @Test
    fun `fails with busy error after the time limit`() {
        // the window never moves: as with a wall clock stepped back, only the monotonic limit ends the wait
        val frozen = UpstreamRateLimiter(1) { 1_000L }.also { it.tryAcquire() }
        val o = read(ups.upstream("a", limiter = frozen))
        advance(4_900)
        assertTrue(!o.done)
        advance(200)
        o
        busy(o)
        assertTrue(o.doneAt.get()!! - start <= 5_000)
        assertTrue(ups.calls.isEmpty())
        assertEquals(0, RateLimitWait.waiting(chain))
    }

    @Test
    fun `zero limit keeps the old behaviour`() {
        RateLimitWait.configure(Duration.ZERO, null)
        val o = read(ups.upstream("a", limiter = full()))
        assertEquals(start, o.doneAt.get())
        busy(o)
    }

    @Test
    fun `all paused fails at once`() {
        val g = gate("a").also { it.onHttpStatus(429, "60") }
        val o = read(ups.upstream("a", limiter = limiter(5), gate = g))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.error.get() != null)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `some paused, the rest full waits for the full ones`() {
        val g = gate("a").also { it.onHttpStatus(429, "60") }
        val o = read(ups.upstream("a", limiter = limiter(5), gate = g), ups.upstream("b", limiter = full()))
        assertTrue(!o.done)
        advance(1_000)
        assertTrue(o.value.get() != null)
        assertEquals(listOf("b"), ups.calls.toList())
    }

    @Test
    fun `out of daily budget fails at once`() {
        val g = gate("a", dailyLimit = 1).also { it.acquire(routed = true) }
        val o = read(ups.upstream("a", limiter = limiter(5), gate = g))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.error.get() != null)
    }

    @Test
    fun `no matching upstream fails at once with the usual error`() {
        val knobs = RateLimitTestUpstreams.Knobs(matches = false)
        val o = read(
            ups.upstream("a", limiter = limiter(5), knobs = knobs),
            matcher = RateLimitTestUpstreams.KnobMatcher(mapOf("a" to knobs)),
        )
        assertEquals(start, o.doneAt.get())
        val err = o.error.get() as RpcException
        assertTrue(err.rpcMessage.startsWith("No response for method eth_call"))
        assertTrue(!err.rpcMessage.contains("busy"))
    }

    @Test
    fun `retryable error, then waits for the full upstream`() {
        val a = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse.error(-32000, "header not found")) })
        val o = read(ups.upstream("a", limiter = limiter(5), knobs = a), ups.upstream("b", limiter = full()))
        assertTrue(!o.done)
        advance(1_000)
        assertTrue(o.value.get() != null)
        assertEquals(listOf("a", "b"), ups.calls.toList())
    }

    @Test
    fun `retryable error, time runs out, returns that error`() {
        val a = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse.error(-32000, "header not found")) })
        val frozen = UpstreamRateLimiter(1) { 1_000L }.also { it.tryAcquire() }
        val o = read(ups.upstream("a", limiter = limiter(50), knobs = a), ups.upstream("b", limiter = frozen))
        advance(6_000)
        o
        val err = o.error.get() as ChainException
        assertEquals("header not found", err.error.message)
        // a is not called again while b, never tried, waits
        assertEquals(1, ups.calls.count { it == "a" })
    }

    @Test
    fun `non-retryable error doesn't wait`() {
        val a = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse.error(3, "execution reverted")) })
        val o = read(ups.upstream("a", limiter = limiter(5), knobs = a), ups.upstream("b", limiter = full()))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.error.get() is ChainException)
        assertEquals(0, RateLimitWait.waiting(chain))
    }

    @Test
    fun `failed provider's full keys don't make a wait`() {
        val a = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse.error(-32000, "internal error")) })
        val o = read(
            ups.upstream("p1", limiter = limiter(5), provider = "p", knobs = a),
            ups.upstream("p2", limiter = full(), provider = "p"),
        )
        assertEquals(start, o.doneAt.get())
        assertEquals(listOf("p1"), ups.calls.toList())
    }

    @Test
    fun `null from one, waits for the full one with not-null quorum`() {
        val a = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse("null".toByteArray(), null)) })
        val b = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse("\"0x2\"".toByteArray(), null)) })
        val o = read(ups.upstream("a", limiter = limiter(5), knobs = a), ups.upstream("b", limiter = full(), knobs = b), quorum = NotNullQuorum())
        assertTrue(!o.done)
        advance(1_000)
        assertEquals("\"0x2\"", String(o.value.get()!!.value))
    }

    @Test
    fun `pause that starts during the wait ends it at wake`() {
        val g = gate("a")
        val o = read(ups.upstream("a", limiter = full(), gate = g))
        g.onHttpStatus(429, "60")
        advance(1_000)
        o
        assertEquals(11_050L, o.doneAt.get())
        assertTrue(o.error.get() != null)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `cancel during the wait sends nothing`() {
        val l = full()
        val o = read(ups.upstream("a", limiter = l))
        o.disposable.dispose()
        assertEquals(0, RateLimitWait.waiting(chain))
        advance(2_000)
        assertTrue(ups.calls.isEmpty())
        // no permit was taken for it in the new window
        assertTrue(l.tryAcquire())
    }

    @Test
    fun `no wait above the cap of waiting requests`() {
        RateLimitWait.configure(Duration.ofSeconds(5), 1)
        val first = read(ups.upstream("a", limiter = full()))
        val second = read(ups.upstream("b", limiter = full()))
        assertTrue(!first.done)
        assertEquals(start, second.doneAt.get())
        busy(second)
        advance(1_000)
        assertTrue(first.value.get() != null)
    }

    @Test
    fun `wait budget doesn't count the upstream response time`() {
        // a answers after 3s with a retryable error, b is full until then and after
        val a = RateLimitTestUpstreams.Knobs(
            answer = { Mono.delay(Duration.ofSeconds(3), vts).map { ChainResponse.error(-32000, "header not found") } },
        )
        val b = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse("\"0x2\"".toByteArray(), null)) })
        val bl = UpstreamRateLimiter(1) { 1_000L }.also { it.tryAcquire() }
        val o = read(ups.upstream("a", limiter = limiter(5), knobs = a), ups.upstream("b", limiter = bl, knobs = b))
        advance(3_000)
        assertTrue(!o.done)
        // 4.9s of waits after the answer: under the limit, still waiting
        advance(4_900)
        assertTrue(!o.done)
        advance(300)
        assertTrue(o.done)
    }

    @Test
    fun `internal calls never wait`() {
        val l = full()
        val g = UpstreamGate("a", l, null, clock)
        assertTrue(g.acquire(routed = false) != null)
        assertEquals(0, RateLimitWait.waiting(chain))
    }

    @Test
    fun `upstream without rate-limit never waits`() {
        val knobs = RateLimitTestUpstreams.Knobs(matches = false)
        val o = read(
            ups.upstream("a", knobs = knobs),
            matcher = RateLimitTestUpstreams.KnobMatcher(mapOf("a" to knobs)),
        )
        assertEquals(start, o.doneAt.get())
        assertNull(o.value.get())
    }

    @Test
    fun `call refused by the gate after selection goes to the next upstream`() {
        val closed = gate("a").also { it.onHttpStatus(429, "60") }
        val o = read(ups.upstream("a", limiter = limiter(5), readerGate = closed), ups.upstream("b", limiter = limiter(5)))
        assertTrue(o.value.get() != null)
        assertEquals(listOf("b"), ups.calls.toList())
    }

    @Test
    fun `burst above capacity is spread over the next windows`() {
        // as arb1: 5 keys at 20/s and 5 at 10/s, 150/s in all
        val sent = java.util.concurrent.ConcurrentHashMap<Pair<String, Long>, java.util.concurrent.atomic.AtomicInteger>()
        val limits = HashMap<String, Int>()
        val upstreams = (0 until 10).map { i ->
            val id = "u$i"
            val max = if (i < 5) 20 else 10
            limits[id] = max
            val knobs = RateLimitTestUpstreams.Knobs(
                answer = {
                    sent.computeIfAbsent(id to vts.now(TimeUnit.SECONDS)) { java.util.concurrent.atomic.AtomicInteger() }.incrementAndGet()
                    Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
                },
            )
            ups.upstream(id, if (i < 5) UpstreamRole.SECONDARY else UpstreamRole.FALLBACK, limiter = limiter(max), knobs = knobs)
        }
        val all = (0 until 466).map { read(*upstreams.toTypedArray()) }

        advance(4_000)

        assertTrue(all.all { it.value.get() != null }, "failed: ${all.count { it.value.get() == null }}")
        assertTrue(all.maxOf { it.doneAt.get()!! } - start < 4_000)
        sent.forEach { (key, n) -> assertTrue(n.get() <= limits[key.first]!!, "$key got ${n.get()}") }
        assertEquals(466, ups.calls.size)
    }

    @Test
    fun `upstreams that answered with an error don't make a wait for their retries`() {
        val err = RateLimitTestUpstreams.Knobs(answer = { Mono.just(ChainResponse.error(-32000, "header not found")) })
        val o = read(ups.upstream("a", limiter = limiter(3), knobs = err), ups.upstream("b", limiter = limiter(3), knobs = err))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.error.get() is ChainException)
        // each called while it had a permit, then the request ends instead of waiting to call them again
        assertEquals(6, ups.calls.size)
        advance(5_000)
        assertEquals(6, ups.calls.size)
    }
}
