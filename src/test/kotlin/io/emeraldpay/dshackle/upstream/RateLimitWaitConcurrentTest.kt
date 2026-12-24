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
        val sent = ConcurrentHashMap<String, MutableList<Long>>()
        val upstreams = (0 until 3).map { i ->
            val id = "u$i"
            val knobs = RateLimitTestUpstreams.Knobs(
                answer = {
                    sent.computeIfAbsent(id) { java.util.Collections.synchronizedList(ArrayList()) }.add(System.nanoTime())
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

        // 15/s in all: 40 requests need under 2s, well inside the 5s limit
        assertEquals(requests, ok.get(), "failed: $failed")
        sent.forEach { (id, times) ->
            val sorted = times.sorted()
            // a second's budget at once, then one every 200ms: 5 + 4 in any second, 1 more for the timing slack
            sorted.forEachIndexed { i, t ->
                val inSecond = sorted.subList(i, sorted.size).count { it - t < 1_000_000_000L }
                assertTrue(inSecond <= 10, "$id got $inSecond in a second")
            }
            // and the even rate after the first second's budget
            if (sorted.size > 5) {
                val spread = sorted.last() - sorted[4]
                assertTrue(spread >= (sorted.size - 6) * 180_000_000L, "$id: ${sorted.size} calls in ${spread / 1_000_000}ms")
            }
        }
        assertEquals(0, RateLimitWait.waiting(Chain.ETHEREUM__MAINNET))
    }
}
