package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.quorum.AlwaysQuorum
import io.emeraldpay.dshackle.quorum.QuorumRequestReader
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * Real threads and real time: a burst from many threads waits for the next windows and no upstream
 * gets more than its rate-limit in any one second.
 */
class RateLimitWaitConcurrentTest {

    @AfterEach
    fun reset() = RateLimitWait.reset()

    @Test
    fun `concurrent burst keeps every upstream within its limit`() {
        val ups = RateLimitTestUpstreams()
        val sent = ConcurrentHashMap<Pair<String, Long>, AtomicInteger>()
        val upstreams = (0 until 3).map { i ->
            val id = "u$i"
            val knobs = RateLimitTestUpstreams.Knobs(
                answer = {
                    sent.computeIfAbsent(id to System.currentTimeMillis() / 1000) { AtomicInteger() }.incrementAndGet()
                    Mono.just(ChainResponse("\"0x1\"".toByteArray(), null))
                },
            )
            ups.upstream(id, limiter = UpstreamRateLimiter(5), knobs = knobs)
        }
        val requests = 40
        val ok = AtomicInteger()
        val failed = ConcurrentHashMap.newKeySet<String>()
        val start = CountDownLatch(1)
        val done = CountDownLatch(requests)
        val pool = Executors.newFixedThreadPool(8)
        try {
            repeat(requests) {
                pool.submit {
                    start.await()
                    try {
                        val apis = FilteredApis(Chain.ETHEREUM__MAINNET, upstreams, Selector.empty, it, 3)
                        QuorumRequestReader(apis, AlwaysQuorum())
                            .read(ChainRequest("eth_call", ListParams()))
                            .block(Duration.ofSeconds(10))
                        ok.incrementAndGet()
                    } catch (e: Throwable) {
                        failed.add(e.message ?: e.toString())
                    } finally {
                        done.countDown()
                    }
                }
            }
            start.countDown()
            assertTrue(done.await(15, TimeUnit.SECONDS))
        } finally {
            pool.shutdownNow()
        }

        // 15/s in all: 40 requests need 3 windows, well inside the 5s limit
        assertEquals(requests, ok.get(), "failed: $failed")
        sent.forEach { (key, n) -> assertTrue(n.get() <= 5, "$key got ${n.get()}") }
        assertEquals(0, RateLimitWait.waiting(Chain.ETHEREUM__MAINNET))
    }
}
