package io.emeraldpay.dshackle.cache

import io.emeraldpay.dshackle.data.BlockContainer
import io.emeraldpay.dshackle.data.BlockId
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.argThat
import org.mockito.kotlin.never
import org.mockito.kotlin.spy
import org.mockito.kotlin.verify

class CachesReorgTest {

    private val txs = spy(TxMemCache())
    private val caches = Caches.newBuilder()
        .setBlockByHash(BlocksMemCache())
        .setBlockByHeight(HeightCache())
        .setTxByHash(txs)
        .build()

    private fun hash(c: Char) = "0x" + c.toString().repeat(64)

    private fun block(height: Long, hash: Char, parent: Char): BlockContainer {
        val json = """{"number":"0x${height.toString(16)}","hash":"${hash(hash)}","parentHash":"${hash(parent)}",""" +
            """"timestamp":"0x1","difficulty":"0x0","transactions":["0x${"f".repeat(64)}"]}"""
        return BlockContainer.fromEthereumJson(json.toByteArray(), "up")
    }

    private fun heightOf(height: Long): BlockId? = caches.getBlockHashByHeight().read(height).block()

    @Test
    fun `same block cached again keeps its transactions`() {
        val b = block(100, 'a', '0')
        caches.cache(Caches.Tag.LATEST, b)
        caches.cache(Caches.Tag.LATEST, b)

        verify(txs, never()).evict(any<BlockContainer>())
    }

    @Test
    fun `new head at the same height evicts the replaced block`() {
        caches.cache(Caches.Tag.LATEST, block(100, 'a', '0'))
        caches.cache(Caches.Tag.LATEST, block(100, 'b', '0'))

        verify(txs).evict(argThat<BlockContainer> { hash == BlockId.from(hash('a')) })
        assertEquals(BlockId.from(hash('b')), heightOf(100))
    }

    @Test
    fun `head that skips the reorged heights evicts orphaned ancestors`() {
        caches.cache(Caches.Tag.LATEST, block(100, 'a', '0'))
        caches.cache(Caches.Tag.LATEST, block(101, 'b', 'a'))
        // the new fork d <- e <- 9: only e was seen, through a client request, then the head jumps to 9
        caches.cache(Caches.Tag.REQUESTED, block(101, 'e', 'd'))
        caches.cache(Caches.Tag.LATEST, block(102, '9', 'e'))

        verify(txs).evict(argThat<BlockContainer> { hash == BlockId.from(hash('b')) })
        verify(txs).evict(argThat<BlockContainer> { hash == BlockId.from(hash('a')) })
        assertEquals(BlockId.from(hash('e')), heightOf(101))
        assertEquals(BlockId.from(hash('d')), heightOf(100))
    }

    @Test
    fun `requested block doesn't replace a known block at its height`() {
        caches.cache(Caches.Tag.LATEST, block(100, 'a', '0'))
        caches.cache(Caches.Tag.REQUESTED, block(100, 'b', '0'))
        caches.cache(Caches.Tag.REQUESTED, block(99, 'c', '0'))

        verify(txs, never()).evict(any<BlockContainer>())
        assertEquals(BlockId.from(hash('a')), heightOf(100))
        assertEquals(BlockId.from(hash('c')), heightOf(99))
        assertNull(heightOf(98))
    }
}
