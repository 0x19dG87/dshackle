package io.emeraldpay.dshackle.cache

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.reader.RequestReader
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import io.lettuce.core.api.reactive.RedisReactiveCommands
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.mock
import reactor.core.publisher.Mono
import reactor.core.publisher.Sinks
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class PinnedRequestsTest {

    private val hash = "0xd64f6041d2374ae7b65f290b1e8c95f3665e07d650ba5d878d2f48cbd33b1ed5"

    private fun call(gas: String = "0x2faf080", to: String = "0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c") =
        ListParams(mapOf("to" to to, "gas" to gas, "input" to "0x313ce567", "data" to "0x313ce567"), mapOf("blockHash" to hash))

    @Test
    fun `pinned requests have a key`() {
        assertNotNull(PinnedRequests.key("eth_getBlockReceipts", ListParams(mapOf("blockHash" to hash))))
        assertNotNull(PinnedRequests.key("eth_getBlockReceipts", ListParams(hash)))
        assertNotNull(PinnedRequests.key("eth_getBlockByHash", ListParams(hash, true)))
        assertNotNull(PinnedRequests.key("eth_call", call()))
        assertNotNull(PinnedRequests.key("eth_call", ListParams(mapOf("to" to "0x1"), hash)))
    }

    @Test
    fun `requests that may change have no key`() {
        assertNull(PinnedRequests.key("eth_getBlockReceipts", ListParams("0x1fef8f69")))
        assertNull(PinnedRequests.key("eth_getBlockReceipts", ListParams("latest")))
        // without transactions it goes to the block cache
        assertNull(PinnedRequests.key("eth_getBlockByHash", ListParams(hash, false)))
        assertNull(PinnedRequests.key("eth_getBlockByNumber", ListParams("0x1fef8f69", true)))
        assertNull(PinnedRequests.key("eth_call", ListParams(mapOf("to" to "0x1"), "latest")))
        assertNull(PinnedRequests.key("eth_call", ListParams(mapOf("to" to "0x1"), "0x1fef8f69")))
        assertNull(PinnedRequests.key("eth_call", ListParams(mapOf("to" to "0x1"), mapOf("blockHash" to hash, "requireCanonical" to true))))
        assertNull(PinnedRequests.key("eth_call", ListParams(mapOf("to" to "0x1"), hash, mapOf<String, Any>())))
        assertNull(PinnedRequests.key("eth_getLogs", ListParams(mapOf("fromBlock" to "0x1", "toBlock" to "0x2"))))
        // a provider may answer [] for a block it hasn't seen yet
        assertNull(PinnedRequests.key("eth_getLogs", ListParams(mapOf("blockHash" to hash, "topics" to listOf("0x9c")))))
        assertNull(PinnedRequests.key("eth_getBlockReceipts", ListParams(mapOf("blockHash" to "0x12"))))
    }

    @Test
    fun `key ignores case and key order, keeps every call field`() {
        val a = PinnedRequests.key("eth_call", call())
        val b = PinnedRequests.key(
            "eth_call",
            ListParams(
                linkedMapOf("data" to "0x313CE567", "input" to "0x313ce567", "gas" to "0x2FAF080", "to" to "0xBB4CDB9CBD36B01BD1CBAEBF2DE08D9173BC095C"),
                mapOf("blockHash" to hash.uppercase().replace("0X", "0x")),
            ),
        )
        assertEquals(a, b)
        assertNotEquals(a, PinnedRequests.key("eth_call", call(gas = "0x1")))
        assertNotEquals(a, PinnedRequests.key("eth_call", call(to = "0x0555e30da8f98308edb960aa94c0db47230d2b9c")))
        assertNotEquals(a, PinnedRequests.key("eth_estimateGas", call()))
    }

    private class FakeRedis {
        val data = ConcurrentHashMap<String, ByteArray>()
        val ttl = ConcurrentHashMap<String, Long>()
        val commands: RedisReactiveCommands<String, ByteArray> = mock {
            on { get(any()) } doAnswer { Mono.justOrEmpty(data[it.getArgument<String>(0)]) }
            on { setex(any(), any(), anyOrNull()) } doAnswer {
                val key = it.getArgument<String>(0)
                data[key] = it.getArgument(2)
                ttl[key] = it.getArgument(1)
                Mono.just("OK")
            }
        }
    }

    private fun result(value: String) = RequestReader.Result(value.toByteArray(), null, 1, emptyList(), null)

    @Test
    fun `miss calls once and keeps the answer, hit doesn't call`() {
        val redis = FakeRedis()
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET).also { it.redis = redis.commands }
        val calls = AtomicInteger()
        val upstream = Mono.fromCallable { calls.incrementAndGet(); result("\"0x12\"") }
        val key = PinnedRequests.key("eth_call", call())!!

        assertArrayEquals("\"0x12\"".toByteArray(), cache.read("eth_call", key, upstream).block(Duration.ofSeconds(1))!!.value)
        assertEquals(1, calls.get())
        assertEquals(PinnedRequests.DEFAULT_TTL.seconds, redis.ttl.values.single())

        assertArrayEquals("\"0x12\"".toByteArray(), cache.read("eth_call", key, upstream).block(Duration.ofSeconds(1))!!.value)
        assertEquals(1, calls.get())
    }

    @Test
    fun `identical requests in flight share one call`() {
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET).also { it.redis = FakeRedis().commands }
        val calls = AtomicInteger()
        val answer = Sinks.one<RequestReader.Result>()
        val upstream = Mono.defer { calls.incrementAndGet(); answer.asMono() }
        val key = PinnedRequests.key("eth_getBlockReceipts", ListParams(mapOf("blockHash" to hash)))!!

        val got = (0 until 5).map { cache.read("eth_getBlockReceipts", key, upstream).toFuture() }
        answer.tryEmitValue(result("[]"))

        got.forEach { assertArrayEquals("[]".toByteArray(), it.get()!!.value) }
        assertEquals(1, calls.get())
    }

    @Test
    fun `without Redis identical requests in flight still share one call`() {
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET)
        val calls = AtomicInteger()
        val answer = Sinks.one<RequestReader.Result>()
        val upstream = Mono.defer { calls.incrementAndGet(); answer.asMono() }
        val key = PinnedRequests.key("eth_call", call())!!

        val got = (0 until 3).map { cache.read("eth_call", key, upstream).toFuture() }
        answer.tryEmitValue(result("\"0x1\""))
        got.forEach { assertTrue(it.get() != null) }
        assertEquals(1, calls.get())

        // once done, the next one calls again: nothing is kept without Redis
        cache.read("eth_call", key, Mono.fromCallable { calls.incrementAndGet(); result("\"0x1\"") }).block()
        assertEquals(2, calls.get())
    }

    @Test
    fun `null and errors are not kept`() {
        val redis = FakeRedis()
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET).also { it.redis = redis.commands }
        val key = PinnedRequests.key("eth_getBlockByHash", ListParams(hash, true))!!

        cache.read("eth_getBlockByHash", key, Mono.just(result("null"))).block()
        assertTrue(redis.data.isEmpty())

        val err = runCatching { cache.read("eth_getBlockByHash", key, Mono.error(IllegalStateException("timeout"))).block() }
        assertTrue(err.isFailure)
        assertTrue(redis.data.isEmpty())

        // the failed call is not reused either
        val ok = cache.read("eth_getBlockByHash", key, Mono.just(result("{\"hash\":\"$hash\"}"))).block()
        assertTrue(ok != null)
        assertEquals(1, redis.data.size)
    }

    @Test
    fun `Redis failure falls back to the upstream`() {
        val broken: RedisReactiveCommands<String, ByteArray> = mock {
            on { get(any()) } doAnswer { Mono.error(IllegalStateException("connection reset")) }
            on { setex(any(), any(), anyOrNull()) } doAnswer { Mono.error(IllegalStateException("connection reset")) }
        }
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET).also { it.redis = broken }
        val key = PinnedRequests.key("eth_call", call())!!
        val res = cache.read("eth_call", key, Mono.just(result("\"0x5\""))).block()
        assertArrayEquals("\"0x5\"".toByteArray(), res!!.value)
    }

    @Test
    fun `stalled Redis falls back to the upstream`() {
        val stalled: RedisReactiveCommands<String, ByteArray> = mock {
            on { get(any()) } doAnswer { Mono.never() }
            on { setex(any(), any(), anyOrNull()) } doAnswer { Mono.never() }
        }
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET, redisTimeout = Duration.ofMillis(50)).also { it.redis = stalled }
        val key = PinnedRequests.key("eth_call", call())!!
        val res = cache.read("eth_call", key, Mono.just(result("\"0x5\""))).block(Duration.ofSeconds(1))
        assertArrayEquals("\"0x5\"".toByteArray(), res!!.value)
    }

    @Test
    fun `TTL is configurable`() {
        val redis = FakeRedis()
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET, Duration.ofSeconds(90)).also { it.redis = redis.commands }
        cache.read("eth_call", PinnedRequests.key("eth_call", call())!!, Mono.just(result("\"0x5\""))).block()
        assertEquals(90L, redis.ttl.values.single())
    }

    @Test
    fun `first caller leaves, the one waiting still gets the answer`() {
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET)
        val calls = AtomicInteger()
        val answer = Sinks.one<RequestReader.Result>()
        val upstream = Mono.defer { calls.incrementAndGet(); answer.asMono() }
        val key = PinnedRequests.key("eth_call", call())!!

        val first = cache.read("eth_call", key, upstream).subscribe()
        val second = cache.read("eth_call", key, upstream).toFuture()
        first.dispose()
        answer.tryEmitValue(result("\"0x7\""))

        assertArrayEquals("\"0x7\"".toByteArray(), second.get(1, TimeUnit.SECONDS)!!.value)
        assertEquals(1, calls.get())
    }

    @Test
    fun `all callers leave, the next one makes a fresh call`() {
        val cache = PinnedRequests(Chain.ETHEREUM__MAINNET)
        val calls = AtomicInteger()
        val cancelled = AtomicInteger()
        val stuck = Mono.defer { calls.incrementAndGet(); Mono.never<RequestReader.Result>() }.doOnCancel { cancelled.incrementAndGet() }
        val key = PinnedRequests.key("eth_call", call())!!

        val a = cache.read("eth_call", key, stuck).subscribe()
        val b = cache.read("eth_call", key, stuck).subscribe()
        a.dispose()
        b.dispose()
        assertEquals(1, cancelled.get())

        val res = cache.read("eth_call", key, Mono.fromCallable { calls.incrementAndGet(); result("\"0x8\"") }).block(Duration.ofSeconds(1))
        assertArrayEquals("\"0x8\"".toByteArray(), res!!.value)
        assertEquals(2, calls.get())
    }
}
