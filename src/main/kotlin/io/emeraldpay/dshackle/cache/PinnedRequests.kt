package io.emeraldpay.dshackle.cache

import com.fasterxml.jackson.databind.SerializationFeature
import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.Global
import io.emeraldpay.dshackle.reader.RequestReader
import io.emeraldpay.dshackle.upstream.rpcclient.CallParams
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import io.lettuce.core.api.reactive.RedisReactiveCommands
import org.slf4j.LoggerFactory
import reactor.core.publisher.Mono
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap

/**
 * Answers of requests pinned to a block by its hash: `eth_call` and `eth_getBlockReceipts` at a block hash,
 * `eth_getBlockByHash` with transactions.
 *
 * Such an answer never changes, and a reorg can't make it wrong: an orphaned block is simply not asked for again.
 * So it's kept in Redis at once, also for the head block. The repeats come within seconds, from clients
 * following the head, so a short TTL is enough and keeps a historical sync from filling Redis. Identical requests in flight at the same time share
 * one upstream call, which matters most for several subgraphs following the head: they ask for the same block
 * within milliseconds, before any answer could be cached.
 */
class PinnedRequests(
    private val chain: Chain,
    private val ttl: Duration = DEFAULT_TTL,
    // a local Redis answers in milliseconds; a slow one must not hold the request
    private val redisTimeout: Duration = REDIS_TIMEOUT,
) {

    companion object {
        private val log = LoggerFactory.getLogger(PinnedRequests::class.java)

        val DEFAULT_TTL: Duration = Duration.ofMinutes(10)

        val REDIS_TIMEOUT: Duration = Duration.ofMillis(500)

        // a bigger answer would crowd out everything else in Redis
        const val MAX_VALUE_BYTES = 8 * 1024 * 1024

        private val HASH = Regex("^0x[0-9a-fA-F]{64}$")
        private val NULL = "null".toByteArray()

        // keys of the call objects in a fixed order, so the same request gives the same key
        private val keyMapper = Global.objectMapper.copy()
            .configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)

        /**
         * @return a key for the request if its answer is pinned to a block hash, else null
         */
        fun key(method: String, params: CallParams): String? {
            val list = (params as? ListParams)?.list ?: return null
            val pinned = when (method) {
                "eth_getBlockByHash" -> list.size == 2 && isHash(list[0]) && list[1] == true
                "eth_getBlockReceipts" -> list.size == 1 && isBlockHash(list[0])
                // a third parameter (state overrides) is left out to keep the key simple
                "eth_call" -> list.size == 2 && isBlockHash(list[1])
                // not eth_getLogs at a blockHash: a provider may answer [] for a block it hasn't seen yet,
                // and a cached [] would hide the events
                else -> false
            }
            if (!pinned) {
                return null
            }
            val json = keyMapper.writeValueAsBytes(normalize(list))
            val digest = MessageDigest.getInstance("SHA-256").digest(json)
            return method + ":" + digest.joinToString("") { "%02x".format(it) }
        }

        private fun isHash(value: Any?): Boolean = value is String && HASH.matches(value)

        // a hash, or an EIP-1898 object with a hash; with requireCanonical the answer depends on the current chain
        private fun isBlockHash(value: Any?): Boolean =
            isHash(value) || (value is Map<*, *> && isHash(value["blockHash"]) && value["requireCanonical"] != true)

        // hex values are the same whatever their case
        private fun normalize(value: Any?): Any? = when (value) {
            is String -> value.lowercase()
            is Map<*, *> -> value.entries.associate { it.key.toString() to normalize(it.value) }.toSortedMap()
            is List<*> -> value.map { normalize(it) }
            else -> value
        }
    }

    @Volatile
    var redis: RedisReactiveCommands<String, ByteArray>? = null

    private val inflight = ConcurrentHashMap<String, Mono<RequestReader.Result>>()

    /**
     * Answers from Redis, or from an identical call already in flight, or makes [call] and keeps its answer.
     */
    fun read(method: String, key: String, call: Mono<RequestReader.Result>): Mono<RequestReader.Result> {
        val cached = redis
            ?.get(redisKey(key))
            // a stalled Redis must not hold the request; Lettuce queues commands while disconnected
            ?.timeout(redisTimeout, Mono.empty())
            ?.map { RequestReader.Result(it, null, 1, emptyList(), null) }
            ?.doOnNext { CacheMetrics.record(method, chain.chainCode, "hit") }
            ?.onErrorResume { err ->
                log.debug("Redis read of a pinned request failed: {}", err.message)
                Mono.empty()
            }
            ?: Mono.empty()
        return cached.switchIfEmpty(Mono.defer { shared(method, key, call) })
    }

    private fun shared(method: String, key: String, call: Mono<RequestReader.Result>): Mono<RequestReader.Result> {
        var made: Mono<RequestReader.Result>? = null
        val existing = inflight.computeIfAbsent(key) {
            lateinit var self: Mono<RequestReader.Result>
            self = call
                .doOnNext { store(key, it) }
                .doFinally { inflight.remove(key, self) }
                .share()
            made = self
            self
        }
        CacheMetrics.record(method, chain.chainCode, if (made != null) "miss" else "shared")
        return existing
    }

    private fun store(key: String, result: RequestReader.Result) {
        val r = redis ?: return
        val value = result.value
        // nothing that may change: null (an upstream without the block yet) or a streamed answer
        if (result.stream != null || value.isEmpty() || value.contentEquals(NULL) || value.size > MAX_VALUE_BYTES) {
            return
        }
        r.setex(redisKey(key), ttl.seconds.coerceAtLeast(1), value)
            .timeout(redisTimeout)
            .subscribe({}, { err -> log.debug("Redis write of a pinned request failed: {}", err.message) })
    }

    private fun redisKey(key: String) = "pinned:${chain.id}:$key"
}
