package io.emeraldpay.dshackle.cache

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.CacheConfig
import io.emeraldpay.dshackle.config.CacheConfigReader
import io.emeraldpay.dshackle.data.BlockContainer
import io.emeraldpay.dshackle.data.BlockId
import io.emeraldpay.dshackle.data.DefaultContainer
import io.emeraldpay.dshackle.data.TxContainer
import io.emeraldpay.dshackle.data.TxId
import io.emeraldpay.dshackle.upstream.Head
import io.emeraldpay.dshackle.upstream.ethereum.json.TransactionReceiptJson
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock

class CachesReorgDepthTest {

    private val head = mock<Head> {
        on { getCurrentHeight() } doReturn 110L
    }
    private val caches = Caches.newBuilder()
        .setReceipts(ReceiptMemCache(16, 3))
        .setReorgDepth(3, HeightCache())
        .build()
        .also { it.setHead(head) }

    private fun hash(c: Char) = "0x" + c.toString().repeat(64)

    private fun block(height: Long, hash: Char, parent: Char = '0'): BlockContainer {
        val json = """{"number":"0x${height.toString(16)}","hash":"${hash(hash)}","parentHash":"${hash(parent)}",""" +
            """"timestamp":"0x1","difficulty":"0x0","transactions":["0x${"f".repeat(64)}"]}"""
        return BlockContainer.fromEthereumJson(json.toByteArray(), "up")
    }

    private fun settled(height: Long): BlockContainer? = caches.getSettledBlocksByHeight().read(height).block()

    @Test
    fun `only blocks fetched at reorg depth are answered by number`() {
        caches.cache(Caches.Tag.LATEST, block(110, 'a'))
        caches.cache(Caches.Tag.REQUESTED, block(108, 'b'), byHeight = true)
        caches.cache(Caches.Tag.REQUESTED, block(107, 'c'), byHeight = true)
        // fetched by hash: may be an orphaned block
        caches.cache(Caches.Tag.REQUESTED, block(106, 'd'), byHeight = false)

        assertNull(settled(110))
        assertNull(settled(108))
        assertEquals(BlockId.from(hash('c')), settled(107)?.hash)
        assertNull(settled(106))
        // latest still comes from the head block
        assertEquals(BlockId.from(hash('a')), caches.getBlocksByHeight().read(110).block()?.hash)
    }

    @Test
    fun `a reorg deeper than the reorg depth drops the settled block`() {
        caches.cache(Caches.Tag.REQUESTED, block(104, 'a', '0'), byHeight = true)
        caches.cache(Caches.Tag.REQUESTED, block(103, 'b', '0'), byHeight = true)
        caches.cache(Caches.Tag.LATEST, block(105, 'c', 'a'))
        assertNotNull(settled(104))

        // the head brings a new block at 104
        caches.cache(Caches.Tag.LATEST, block(104, 'd', 'b'))
        assertNull(settled(104))

        // the head jumps to a block whose parent differs from the one cached at 103
        caches.cache(Caches.Tag.LATEST, block(104, 'e', '9'))
        assertNull(settled(103))
    }

    @Test
    fun `transactions and receipts are cached only at reorg depth`() {
        val fresh = TxId.from(hash('1'))
        val deep = TxId.from(hash('2'))
        caches.cache(Caches.Tag.REQUESTED, TxContainer(109, fresh, BlockId.from(hash('a')), "{}".toByteArray()))
        caches.cache(Caches.Tag.REQUESTED, TxContainer(107, deep, BlockId.from(hash('b')), "{}".toByteArray()))
        caches.cacheReceipt(Caches.Tag.REQUESTED, DefaultContainer<TransactionReceiptJson>(fresh, null, 109, "{}".toByteArray()))
        caches.cacheReceipt(Caches.Tag.REQUESTED, DefaultContainer<TransactionReceiptJson>(deep, null, 107, "{}".toByteArray()))

        assertNull(caches.getTxByHash().read(fresh).block())
        assertNotNull(caches.getTxByHash().read(deep).block())
        assertNull(caches.getReceipts().read(fresh).block())
        assertNotNull(caches.getReceipts().read(deep).block())
    }

    @Test
    fun `reorg depth comes from the chain defaults and the config`() {
        val yaml = """
            cache:
              reorg-depth:
                bsc: 8
        """.trimIndent()
        val config = CacheConfigReader().read(yaml.byteInputStream())!!

        assertEquals(8, config.reorgDepth(Chain.BSC__MAINNET))
        assertEquals(64, config.reorgDepth(Chain.POLYGON__MAINNET))
        assertEquals(CacheConfig.FALLBACK_REORG_DEPTH, config.reorgDepth(Chain.AVALANCHE__MAINNET))

        val withDefault = CacheConfigReader().read("cache:\n  reorg-depth:\n    default: 10".byteInputStream())!!
        assertEquals(10, withDefault.reorgDepth(Chain.POLYGON__MAINNET))

        assertThrows<IllegalArgumentException> {
            CacheConfigReader().read("cache:\n  reorg-depth:\n    nochain: 1".byteInputStream())
        }
    }
}
