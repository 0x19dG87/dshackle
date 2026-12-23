/**
 * Copyright (c) 2020 EmeraldPay, Inc
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.emeraldpay.dshackle.cache

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.Global
import io.emeraldpay.dshackle.data.BlockContainer
import io.emeraldpay.dshackle.data.BlockId
import io.emeraldpay.dshackle.data.DefaultContainer
import io.emeraldpay.dshackle.data.TxContainer
import io.emeraldpay.dshackle.data.TxId
import io.emeraldpay.dshackle.reader.CompoundReader
import io.emeraldpay.dshackle.reader.Reader
import io.emeraldpay.dshackle.upstream.Head
import io.emeraldpay.dshackle.upstream.ethereum.json.BlockJson
import io.emeraldpay.dshackle.upstream.ethereum.json.TransactionJson
import io.emeraldpay.dshackle.upstream.ethereum.json.TransactionReceiptJson
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.reactive.RedisReactiveCommands
import org.slf4j.LoggerFactory
import reactor.core.publisher.Flux
import reactor.core.publisher.Mono

open class Caches(
    private val memBlocksByHash: BlocksMemCache,
    private val blocksByHeight: HeightCache,
    private val memTxsByHash: TxMemCache,
    private val memReceipts: ReceiptMemCache,
    private var redisBlocksByHash: BlocksRedisCache?,
    private var redisTxsByHash: TxRedisCache?,
    private var redisReceipts: ReceiptRedisCache?,
    private var redisHeightByHashCache: HeightByHashRedisCache?,
    private val cacheEnabled: Boolean,
    private val chain: Chain = Chain.UNSPECIFIED,
    // blocks a reorg can still replace: data used to answer by number or by tx is cached only below that depth
    val reorgDepth: Int = 0,
    // height -> hash of blocks that were already reorgDepth deep when cached
    private val settledHeights: HeightCache = HeightCache(),
) {

    companion object {
        private val log = LoggerFactory.getLogger(Caches::class.java)

        // deeper reorgs are left to the cache size and TTLs
        private const val MAX_REORG_DEPTH = 64

        @JvmStatic
        fun newBuilder(): Builder {
            return Builder()
        }

        @JvmStatic
        fun default(): Caches {
            return newBuilder().build()
        }
    }

    private val memHeightByHash: HeightByHashMemCache = HeightByHashMemCache()

    // answers pinned to a block hash, in Redis once it's connected
    @Volatile
    private var pinned = PinnedRequests(chain)

    /**
     * Keep answers pinned to a block hash for this long. Set before Redis is connected.
     */
    fun setPinnedTtl(ttl: java.time.Duration) {
        pinned = PinnedRequests(chain, ttl).also { it.redis = pinned.redis }
    }

    @Volatile
    var pinnedEnabled: Boolean = true

    /**
     * The cache of requests pinned to a block hash, null when caching is off for the chain.
     */
    fun getPinned(): PinnedRequests? = pinned.takeIf { cacheEnabled && pinnedEnabled }

    fun setPinnedRedis(redis: RedisReactiveCommands<String, ByteArray>) {
        pinned.redis = redis
    }

    @Volatile
    private var blocksByHash: Reader<BlockId, BlockContainer>

    @Volatile
    private var unmeteredBlocksByHash: Reader<BlockId, BlockContainer>

    @Volatile
    private var txsByHash: Reader<TxId, TxContainer>

    @Volatile
    private var receiptByHash: Reader<TxId, ByteArray>
    private val heightByNumber: Reader<Long, BlockId>
    private val settledHeightByNumber: Reader<Long, BlockId>

    private var head: Head? = null

    init {
        val chainCode = chain.chainCode
        val initRedisBlocks = redisBlocksByHash
        val baseBlocksByHash = if (initRedisBlocks == null) {
            memBlocksByHash
        } else {
            CompoundReader(memBlocksByHash, initRedisBlocks)
        }
        unmeteredBlocksByHash = baseBlocksByHash
        blocksByHash = MetricsTrackingReader(baseBlocksByHash, "blocks", chainCode)

        val initRedisTx = redisTxsByHash
        val baseTxsByHash = if (initRedisTx == null) {
            memTxsByHash
        } else {
            CompoundReader(memTxsByHash, initRedisTx)
        }
        txsByHash = MetricsTrackingReader(baseTxsByHash, "tx", chainCode)

        val initRedisReceipts = redisReceipts
        val baseReceiptByHash = if (initRedisReceipts == null) {
            memReceipts
        } else {
            CompoundReader(memReceipts, initRedisReceipts)
        }
        receiptByHash = MetricsTrackingReader(baseReceiptByHash, "receipts", chainCode)

        heightByNumber = MetricsTrackingReader(blocksByHeight, "height", chainCode)
        settledHeightByNumber = MetricsTrackingReader(settledHeights, "height", chainCode)
    }

    /**
     * Wrapper reader that tracks cache hits and misses for metrics.
     */
    private class MetricsTrackingReader<K, V : Any>(
        private val delegate: Reader<K, V>,
        private val cacheType: String,
        private val chainCode: String,
    ) : Reader<K, V> {
        override fun read(key: K): Mono<V> {
            return delegate.read(key)
                .doOnNext {
                    // Record hit when we get a value
                    CacheMetrics.recordHit(cacheType, chainCode)
                }
                .switchIfEmpty(
                    Mono.defer {
                        // Record miss when the result is empty
                        CacheMetrics.recordMiss(cacheType, chainCode)
                        Mono.empty()
                    },
                )
        }
    }

    fun setHead(head: Head) {
        this.head = head
        redisTxsByHash?.head = head
        redisReceipts?.head = head
    }

    fun upgradeWithRedis(redisConnection: StatefulRedisConnection<String, ByteArray>) {
        val reactive = redisConnection.reactive()
        val chainCode = chain.chainCode

        val newRedisBlocks = BlocksRedisCache(reactive, chain)
        val newRedisTx = TxRedisCache(reactive, chain)
        val newRedisReceipts = ReceiptRedisCache(reactive, chain)
        val newRedisHeight = HeightByHashRedisCache(reactive, chain)

        redisBlocksByHash = newRedisBlocks
        redisTxsByHash = newRedisTx
        redisReceipts = newRedisReceipts
        redisHeightByHashCache = newRedisHeight

        // set head on new redis caches if already available
        head?.let { h ->
            newRedisTx.head = h
            newRedisReceipts.head = h
        }

        // rebuild compound readers so read operations also use Redis
        unmeteredBlocksByHash = CompoundReader(memBlocksByHash, newRedisBlocks)
        blocksByHash = MetricsTrackingReader(unmeteredBlocksByHash, "blocks", chainCode)
        txsByHash = MetricsTrackingReader(CompoundReader(memTxsByHash, newRedisTx), "tx", chainCode)
        receiptByHash = MetricsTrackingReader(CompoundReader(memReceipts, newRedisReceipts), "receipts", chainCode)

        pinned.redis = reactive

        log.info("Caches for $chain upgraded with Redis")
    }

    open fun cacheReceipt(tag: Tag, data: DefaultContainer<TransactionReceiptJson>) {
        if (!cacheEnabled) {
            return
        }
        val currentHeight = head?.getCurrentHeight() ?: return
        val height = data.height ?: return
        if (!memReceipts.acceptsRecentBlocks(currentHeight - height)) {
            return
        }
        memReceipts.add(data).subscribe()
        // TODO move subscription to the caller
        redisReceipts?.add(data)?.subscribe()
    }

    /**
     * True when a reorg can't replace the block at that height anymore
     */
    fun isSettled(height: Long?): Boolean {
        if (reorgDepth <= 0) {
            return true
        }
        val headHeight = head?.getCurrentHeight() ?: return false
        return height != null && headHeight - height >= reorgDepth
    }

    fun cache(tag: Tag, tx: TxContainer) {
        if (!cacheEnabled) {
            return
        }
        // do not cache transactions that are not in a block yet, or in a block a reorg can still replace
        if (tx.blockId == null || !isSettled(tx.height)) {
            return
        }
        memTxsByHash.add(tx)
        val redisTx = redisTxsByHash ?: return
        // TODO move subscription to the caller
        // not the metered reader: this lookup isn't a client request
        unmeteredBlocksByHash.read(tx.blockId).flatMap { block ->
            redisTx.add(tx, block)
        }.subscribe()
    }

    /**
     * @param byHeight the block was fetched by its number, so it was the upstream's canonical block at that height;
     * a block fetched by hash may be an orphaned one
     */
    @JvmOverloads
    fun cache(tag: Tag, block: BlockContainer, byHeight: Boolean = false) {
        if (!cacheEnabled) {
            return
        }
        val canonical = reorgDepth <= 0 || byHeight
        val job = ArrayList<Mono<Void>>()

        redisHeightByHashCache?.add(block)?.let(job::add)

        if (tag == Tag.LATEST) {
            // for LATEST data cache it in memory, it may be short living so better to avoid Redis
            memoizeBlock(block)
        } else if (tag == Tag.REQUESTED) {
            val blockOnlyContainer: BlockContainer?
            var jsonValue: BlockJson<*>? = null
            if (block.full) {
                jsonValue = Global.objectMapper.readValue<BlockJson<*>>(block.json, BlockJson::class.java)
                // shouldn't cache block json with transactions, separate txes and blocks with refs
                val blockOnly = jsonValue.withoutTransactionDetails()
                blockOnlyContainer = BlockContainer.from(blockOnly)
            } else {
                blockOnlyContainer = block
            }
            memoizeBlock(blockOnlyContainer, fromHead = false, canonical = canonical)
            redisBlocksByHash?.add(blockOnlyContainer)?.let(job::add)

            // now cache only transactions
            jsonValue?.let { value ->
                val plainTransactions = value.transactions.filterIsInstance<TransactionJson>()
                if (plainTransactions.isNotEmpty() && canonical && isSettled(block.height)) {
                    val transactions = plainTransactions.map { tx ->
                        TxContainer.from(tx)
                    }
                    val currentRedisTx = redisTxsByHash
                    if (currentRedisTx != null) {
                        job.add(
                            Flux.fromIterable(transactions)
                                .doOnNext { memTxsByHash.add(it) }
                                .flatMap { currentRedisTx.add(it, block) }
                                .then(),
                        )
                    }
                }
            }
        }
        Flux.fromIterable(job).flatMap { it }.subscribe() // TODO move out to a caller
    }

    /**
     * Cache the block only in memory
     *
     * @param fromHead true for a block of the chain head; other blocks may come from a lagging upstream
     * on an orphaned fork, so they don't replace a known block at their height
     * @param canonical the block was fetched by its number, see [cache]
     */
    fun memoizeBlock(block: BlockContainer, fromHead: Boolean = true, canonical: Boolean = false) {
        memBlocksByHash.add(block)
        memHeightByHash.add(block)
        if (!fromHead) {
            blocksByHeight.addIfAbsent(block)
            if (reorgDepth > 0 && canonical && isSettled(block.height)) {
                // fetched from an upstream already this deep, so it's the canonical block
                settledHeights.set(block.height, block.hash)?.let { evict(it) }
            }
            return
        }
        // evict cached transactions if an existing block was updated
        blocksByHeight.add(block)?.let { replaced(block.height, it) }
        evictOrphanedAncestors(block)
    }

    /**
     * The head may skip the replaced heights of a reorg and only show the new tip,
     * so follow its parents down while they differ from the blocks cached at their heights.
     */
    private fun evictOrphanedAncestors(block: BlockContainer) {
        var current = block
        repeat(MAX_REORG_DEPTH) {
            val parentHash = current.parentHash ?: return
            val height = current.height - 1
            val cached = blocksByHeight.get(height) ?: return
            if (cached == parentHash) {
                return
            }
            log.info("Reorg on $chain at height $height: evicting cached block $cached")
            blocksByHeight.set(height, parentHash)
            replaced(height, cached)
            current = memBlocksByHash.get(parentHash) ?: return
        }
    }

    /**
     * A reorg replaced the block at that height: even a settled block there is wrong now,
     * so the next request by number goes to an upstream
     */
    private fun replaced(height: Long, blockId: BlockId) {
        settledHeights.remove(height)
        evict(blockId)
    }

    fun evict(blockId: BlockId) {
        var evicted = false
        redisBlocksByHash?.evict(blockId)
        memBlocksByHash.get(blockId)?.let { block ->
            memTxsByHash.evict(block)
            redisTxsByHash?.evict(block)
            memReceipts.evict(block)
            evicted = true
        }
        if (!evicted) {
            memTxsByHash.evict(blockId)
        }
    }

    fun getBlocksByHash(): Reader<BlockId, BlockContainer> {
        return blocksByHash
    }

    fun getBlockHashByHeight(): Reader<Long, BlockId> {
        return heightByNumber
    }

    fun getBlocksByHeight(): Reader<Long, BlockContainer> {
        return BlockByHeight(heightByNumber, blocksByHash)
    }

    /**
     * Blocks by height that a reorg can't replace anymore; the head blocks are added only when fetched again that deep
     */
    fun getSettledBlocksByHeight(): Reader<Long, BlockContainer> {
        if (reorgDepth <= 0) {
            return getBlocksByHeight()
        }
        return BlockByHeight(settledHeightByNumber, blocksByHash)
    }

    fun getTxByHash(): Reader<TxId, TxContainer> {
        return txsByHash
    }

    fun getReceipts(): Reader<TxId, ByteArray> {
        return receiptByHash
    }

    open fun getLastHeightByHash(): Reader<BlockId, Long> {
        return memHeightByHash
    }

    fun getRedisHeightByHash(): HeightByHashCache? {
        return redisHeightByHashCache
    }

    /**
     * Returns a reader that resolves block height by hash, checking mem cache first, then Redis if configured.
     */
    open fun getHeightByHash(): Reader<BlockId, Long> {
        val redis = redisHeightByHashCache ?: return memHeightByHash
        return object : Reader<BlockId, Long> {
            override fun read(key: BlockId): Mono<Long> =
                memHeightByHash.read(key).switchIfEmpty(redis.read(key))
        }
    }

    enum class Tag {
        /**
         * Latest data produced by blockchain
         */
        LATEST,

        /**
         * Data requested by client
         */
        REQUESTED,
    }

    class Builder {
        private var blocksByHash: BlocksMemCache? = null
        private var blocksByHeight: HeightCache? = null
        private var txsByHash: TxMemCache? = null
        private var receipts: ReceiptMemCache? = null
        private var redisBlocksByHash: BlocksRedisCache? = null
        private var redisTxsByHash: TxRedisCache? = null
        private var redisReceiptCache: ReceiptRedisCache? = null
        private var redisHeightByHashCache: HeightByHashRedisCache? = null
        private var cacheEnabled: Boolean = true
        private var chain: Chain = Chain.UNSPECIFIED
        private var reorgDepth: Int = 0
        private var settledHeights: HeightCache? = null

        fun setReorgDepth(depth: Int, settledHeights: HeightCache): Builder {
            this.reorgDepth = depth
            this.settledHeights = settledHeights
            return this
        }

        fun setChain(chain: Chain): Builder {
            this.chain = chain
            return this
        }

        fun setBlockByHash(cache: BlocksMemCache): Builder {
            blocksByHash = cache
            return this
        }

        fun setBlockByHash(cache: BlocksRedisCache): Builder {
            redisBlocksByHash = cache
            return this
        }

        fun setBlockByHeight(cache: HeightCache): Builder {
            blocksByHeight = cache
            return this
        }

        fun setTxByHash(cache: TxMemCache): Builder {
            txsByHash = cache
            return this
        }

        fun setTxByHash(cache: TxRedisCache): Builder {
            redisTxsByHash = cache
            return this
        }

        fun setReceipts(cache: ReceiptRedisCache): Builder {
            redisReceiptCache = cache
            return this
        }

        fun setReceipts(cache: ReceiptMemCache): Builder {
            this.receipts = cache
            return this
        }

        fun setHeightByHash(cache: HeightByHashRedisCache): Builder {
            redisHeightByHashCache = cache
            return this
        }

        fun setCacheEnabled(cacheEnabled: Boolean): Builder {
            this.cacheEnabled = cacheEnabled
            return this
        }

        fun build(): Caches {
            if (blocksByHash == null) {
                blocksByHash = BlocksMemCache()
            }
            if (blocksByHeight == null) {
                blocksByHeight = HeightCache()
            }
            if (txsByHash == null) {
                txsByHash = TxMemCache()
            }
            if (receipts == null) {
                receipts = ReceiptMemCache()
            }
            return Caches(
                blocksByHash!!, blocksByHeight!!, txsByHash!!, receipts!!,
                redisBlocksByHash, redisTxsByHash, redisReceiptCache, redisHeightByHashCache, cacheEnabled, chain,
                reorgDepth, settledHeights ?: HeightCache(),
            )
        }
    }
}
