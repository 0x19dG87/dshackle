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
package io.emeraldpay.dshackle.config

import io.emeraldpay.dshackle.Chain

class CacheConfig {

    var redis: Redis? = null
    var memory: Memory = Memory()

    // requests pinned to a block hash (eth_call at a hash, receipts by hash, ...) are cached in Redis
    // and identical ones in flight share one upstream call
    var pinnedRequests: Boolean = true
    var pinnedTtl: java.time.Duration = io.emeraldpay.dshackle.cache.PinnedRequests.DEFAULT_TTL

    class Memory(
        var blocks: Int = 64,
        var heights: Int = 512,
        var txs: Int = 125 * 32,
        // receipts are kept for this many blocks
        var receiptBlocks: Int = 6,
    )

    // per chain overrides of the reorg depth
    var reorgDepth: Map<Chain, Int> = emptyMap()
    var defaultReorgDepth: Int? = null

    /**
     * Blocks under the head a reorg can still replace. Blocks by number, transactions and receipts are cached
     * only below that depth, so the cache never answers with data of an orphaned block.
     */
    fun reorgDepth(chain: Chain): Int =
        reorgDepth[chain] ?: defaultReorgDepth ?: DEFAULT_REORG_DEPTHS[chain] ?: FALLBACK_REORG_DEPTH

    companion object {
        const val FALLBACK_REORG_DEPTH = 6

        // a margin over the deepest reorgs seen; rollups with a sequencer reorg only on its incidents
        val DEFAULT_REORG_DEPTHS = mapOf(
            Chain.ETHEREUM__MAINNET to 5,
            Chain.GNOSIS__MAINNET to 5,
            Chain.BSC__MAINNET to 5,
            Chain.POLYGON__MAINNET to 64,
            Chain.ARBITRUM__MAINNET to 3,
            Chain.OPTIMISM__MAINNET to 3,
            Chain.BASE__MAINNET to 3,
            Chain.UNICHAIN__MAINNET to 3,
            Chain.LINEA__MAINNET to 3,
            Chain.SCROLL__MAINNET to 3,
        )
    }

    class Redis(
        var host: String = "127.0.0.1",
        var port: Int = 6379,
        var db: Int? = 0,
        var password: String? = null,
    )
}
