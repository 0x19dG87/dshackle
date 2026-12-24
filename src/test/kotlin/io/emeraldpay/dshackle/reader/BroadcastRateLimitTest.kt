package io.emeraldpay.dshackle.reader

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.UpstreamsConfig.UpstreamRole
import io.emeraldpay.dshackle.quorum.AlwaysQuorum
import io.emeraldpay.dshackle.quorum.BroadcastQuorum
import io.emeraldpay.dshackle.quorum.MaximumValueQuorum
import io.emeraldpay.dshackle.quorum.QuorumRequestReader
import io.emeraldpay.dshackle.upstream.ChainException
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.FilteredApis
import io.emeraldpay.dshackle.upstream.RateLimitTestUpstreams
import io.emeraldpay.dshackle.upstream.RateLimitWait
import io.emeraldpay.dshackle.upstream.Selector
import io.emeraldpay.dshackle.upstream.Upstream
import io.emeraldpay.dshackle.upstream.UpstreamGate
import io.emeraldpay.dshackle.upstream.UpstreamRateLimiter
import io.emeraldpay.dshackle.upstream.ethereum.rpc.RpcException
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import io.emeraldpay.dshackle.upstream.signature.DisabledSigner
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import reactor.core.Disposable
import reactor.core.publisher.Mono
import reactor.test.scheduler.VirtualTimeScheduler
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class BroadcastRateLimitTest {

    private val ups = RateLimitTestUpstreams()
    private val vts = VirtualTimeScheduler.create()
    private val request = ChainRequest("eth_sendRawTransaction", ListParams("0x1"))
    private val start = 10_400L

    @BeforeEach
    fun setup() {
        RateLimitWait.configure(Duration.ofSeconds(5), null)
        RateLimitWait.scheduler = vts
        RateLimitWait.monotonicNanos = { vts.now(TimeUnit.NANOSECONDS) }
        vts.advanceTimeBy(Duration.ofMillis(start))
    }

    private val outcomes = ArrayList<Outcome>()

    @AfterEach
    fun reset() {
        outcomes.forEach { it.disposable.dispose() }
        // background sends wait up to the limit
        advance(10_000)
        assertEquals(0, RateLimitWait.waiting(Chain.ETHEREUM__MAINNET), "a wait was left counted")
        RateLimitWait.reset()
    }

    private fun limiter(max: Int) = UpstreamRateLimiter(max) { vts.now(TimeUnit.NANOSECONDS) }

    private fun full() = limiter(1).also { it.tryAcquire() }

    // the next free permit is 6s away, after the time limit
    private fun frozenFull() = limiter(1).also { l -> repeat(6) { l.reserve(Long.MAX_VALUE) } }

    private class Outcome {
        val value = AtomicReference<RequestReader.Result?>()
        val error = AtomicReference<Throwable?>()
        val doneAt = AtomicReference<Long?>()
        lateinit var disposable: Disposable
        val done get() = doneAt.get() != null
    }

    private fun read(vararg upstreams: Upstream): Outcome {
        val o = Outcome()
        val now = { vts.now(TimeUnit.MILLISECONDS) }
        o.disposable = BroadcastReader(upstreams.toList(), Selector.empty, DisabledSigner(), BroadcastQuorum())
            .read(request)
            .subscribe(
                { o.value.set(it); o.doneAt.set(now()) },
                { o.error.set(it); o.doneAt.set(now()) },
            )
        outcomes.add(o)
        return o
    }

    private fun advance(ms: Long) = vts.advanceTimeBy(Duration.ofMillis(ms))

    private fun rejected() = RateLimitTestUpstreams.Knobs(answer = { Mono.error(ChainException(1, "rejected")) })

    @Test
    fun `sends only to upstreams with a free permit`() {
        val free = limiter(1)
        val o = read(ups.upstream("full", limiter = frozenFull()), ups.upstream("free", limiter = free))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.value.get() != null)
        assertEquals(listOf("free"), ups.calls.toList())
        assertTrue(!free.tryAcquire(), "the send took the permit")
    }

    @Test
    fun `free fallback is used at once when the main ones are full`() {
        val o = read(ups.upstream("main", limiter = full()), ups.upstream("fb", UpstreamRole.FALLBACK, limiter = limiter(1)))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.value.get() != null)
        assertEquals(listOf("fb"), ups.calls.toList())
        // the main one still gets it after the wait, in background
        advance(1_000)
        assertEquals(listOf("fb", "main"), ups.calls.toList())
    }

    @Test
    fun `all full waits for the next free permit`() {
        val o = read(ups.upstream("a", limiter = full()), ups.upstream("b", limiter = full()))
        assertTrue(!o.done)
        assertTrue(ups.calls.isEmpty())
        advance(1_000)
        assertEquals(start + 1_000, o.doneAt.get())
        assertTrue(o.value.get() != null)
        assertEquals(setOf("a", "b"), ups.calls.toSet())
        assertEquals(2, ups.calls.size)
    }

    @Test
    fun `provider short of a permit gets the call after the reply, once`() {
        val o = read(ups.upstream("a", limiter = limiter(5)), ups.upstream("b", limiter = full()))
        assertEquals(start, o.doneAt.get())
        assertEquals(listOf("a"), ups.calls.toList())
        advance(3_000)
        assertEquals(listOf("a", "b"), ups.calls.toList())
    }

    @Test
    fun `one key per provider, a key with a free permit`() {
        val o = read(
            ups.upstream("p1", limiter = full(), provider = "p"),
            ups.upstream("p2", limiter = limiter(1), provider = "p"),
            ups.upstream("p3", limiter = full(), provider = "p"),
        )
        assertTrue(o.value.get() != null)
        advance(3_000)
        assertEquals(listOf("p2"), ups.calls.toList())
    }

    @Test
    fun `no second send to a provider that failed`() {
        val o = read(ups.upstream("a", limiter = limiter(5), knobs = rejected()), ups.upstream("b", limiter = full()))
        assertTrue(!o.done)
        advance(1_000)
        assertTrue(o.value.get() != null)
        advance(3_000)
        assertEquals(listOf("a", "b"), ups.calls.toList())
    }

    @Test
    fun `all paused fails at once, nothing sent`() {
        val g = UpstreamGate("a", null, null).also { it.onHttpStatus(429, "60") }
        val o = read(ups.upstream("a", limiter = limiter(5), gate = g))
        assertEquals(start, o.doneAt.get())
        val err = o.error.get() as RpcException
        assertEquals("No response for method eth_sendRawTransaction: upstreams are paused", err.rpcMessage)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `busy error at once when nothing can be sent in time`() {
        val o = read(ups.upstream("a", limiter = frozenFull()))
        assertEquals(start, o.doneAt.get())
        val err = o.error.get() as RpcException
        assertEquals("No response for method eth_sendRawTransaction: all upstreams busy, retry later", err.rpcMessage)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `fallback error is returned when the main ones stay full`() {
        val o = read(
            ups.upstream("main", limiter = frozenFull()),
            ups.upstream("fb", UpstreamRole.FALLBACK, limiter = limiter(5), knobs = rejected()),
        )
        advance(6_000)
        val err = o.error.get() as ChainException
        assertEquals("rejected", err.error.message)
        assertEquals(listOf("fb"), ups.calls.toList())
    }

    @Test
    fun `cancel before anything was sent stops the wait`() {
        val o = read(ups.upstream("a", limiter = full()))
        o.disposable.dispose()
        assertEquals(0, RateLimitWait.waiting(Chain.ETHEREUM__MAINNET))
        advance(2_000)
        assertTrue(ups.calls.isEmpty())
    }

    @Test
    fun `zero limit sends only what has a permit now`() {
        RateLimitWait.configure(Duration.ZERO, null)
        val o = read(ups.upstream("a", limiter = full()))
        assertEquals(start, o.doneAt.get())
        assertTrue(o.error.get() is RpcException)
    }

    @Test
    fun `refused by the gate gives the permit back`() {
        val l = limiter(1)
        val closed = UpstreamGate("a", null, null).also { it.onHttpStatus(429, "60") }
        read(ups.upstream("a", limiter = l, readerGate = closed))
        assertTrue(l.tryAcquire())
    }

    @Test
    fun `answers without permits as before when no rate-limit is set`() {
        val o = read(ups.upstream("a"), ups.upstream("b"))
        assertTrue(o.value.get() != null)
        assertEquals(setOf("a", "b"), ups.calls.toSet())
    }

    @Test
    fun `mixed burst keeps every upstream within its limit`() {
        val sent = ConcurrentHashMap<Pair<String, Long>, AtomicInteger>()
        val upstreams = (0 until 3).map { i ->
            val id = "u$i"
            val knobs = RateLimitTestUpstreams.Knobs(
                answer = {
                    sent.computeIfAbsent(id to vts.now(TimeUnit.SECONDS)) { AtomicInteger() }.incrementAndGet()
                    Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
                },
            )
            ups.upstream(id, limiter = limiter(5), knobs = knobs)
        }
        val now = { vts.now(TimeUnit.MILLISECONDS) }
        val calls = (0 until 20).map {
            val o = Outcome()
            val apis = FilteredApis(Chain.ETHEREUM__MAINNET, upstreams, Selector.empty, it, 3)
            o.disposable = QuorumRequestReader(apis, AlwaysQuorum())
                .read(ChainRequest("eth_call", ListParams()))
                .subscribe({ v -> o.value.set(v); o.doneAt.set(now()) }, { e -> o.error.set(e); o.doneAt.set(now()) })
            outcomes.add(o)
            o
        }
        val broadcasts = (0 until 5).map { read(*upstreams.toTypedArray()) }

        advance(5_000)

        assertTrue((calls + broadcasts).all { it.value.get() != null }, "failed: ${(calls + broadcasts).map { it.error.get()?.message }}")
        // after the second's budget at once, permits go at the even rate
        val first = start / 1000
        sent.forEach { (key, n) -> assertTrue(n.get() <= if (key.second == first) 10 else 5, "$key got ${n.get()}") }
        // 20 calls and 5 broadcasts to 3 upstreams each
        assertEquals(35, ups.calls.size)
    }

    @Test
    fun `max-value read sends nothing after its answer`() {
        val o = Outcome()
        o.disposable = BroadcastReader(
            listOf(ups.upstream("a", limiter = limiter(1)), ups.upstream("b", limiter = full())),
            Selector.empty,
            DisabledSigner(),
            MaximumValueQuorum(),
        ).read(ChainRequest("eth_getTransactionCount", ListParams("0x1", "latest")))
            .subscribe({ o.value.set(it) }, { o.error.set(it) })
        outcomes.add(o)
        assertTrue(o.value.get() != null)
        advance(5_000)
        assertEquals(listOf("a"), ups.calls.toList())
    }

    private fun queued(max: Int, reserved: Int) = limiter(max).also { l -> repeat(reserved) { l.reserve(Long.MAX_VALUE) } }

    @Test
    fun `providers short of a permit each get the call when their own permit is free`() {
        val sentAt = ConcurrentHashMap<String, Long>()
        fun knobs(id: String) = RateLimitTestUpstreams.Knobs(
            answer = {
                sentAt[id] = vts.now(TimeUnit.MILLISECONDS)
                Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
            },
        )
        // a's next permit is 1s away, b's 2s
        val o = read(ups.upstream("a", limiter = queued(1, 1), knobs = knobs("a")), ups.upstream("b", limiter = queued(1, 2), knobs = knobs("b")))
        advance(3_000)
        assertEquals(start + 1_000, o.doneAt.get())
        assertEquals(mapOf("a" to start + 1_000, "b" to start + 2_000), sentAt.toMap())
    }

    @Test
    fun `provider paused during the wait gets nothing and its permit back`() {
        val g = UpstreamGate("b", null, null)
        val bl = queued(1, 2)
        val o = read(ups.upstream("a", limiter = queued(1, 1)), ups.upstream("b", limiter = bl, gate = g))
        g.onHttpStatus(429, "60")
        advance(3_000)
        assertTrue(o.value.get() != null)
        assertEquals(listOf("a"), ups.calls.toList())
        // b's reserved permit was given back: its next free one is as before the reservation
        assertEquals(0L, bl.nextFree())
    }

    @Test
    fun `fallback waits only when no main provider gets a permit in time`() {
        val o = read(
            ups.upstream("main", limiter = queued(1, 1)),
            ups.upstream("fb", UpstreamRole.FALLBACK, limiter = queued(1, 1)),
        )
        advance(3_000)
        assertTrue(o.value.get() != null)
        assertEquals(listOf("main"), ups.calls.toList())
    }
}
