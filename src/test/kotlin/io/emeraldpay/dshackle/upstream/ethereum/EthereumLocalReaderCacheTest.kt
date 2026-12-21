package io.emeraldpay.dshackle.upstream.ethereum

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.data.BlockContainer
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.FollowHead
import io.emeraldpay.dshackle.upstream.Head
import io.emeraldpay.dshackle.upstream.Selector
import io.emeraldpay.dshackle.upstream.calls.DefaultEthereumMethods
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import org.mockito.kotlin.any
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration

class EthereumLocalReaderCacheTest {

    private val methods = DefaultEthereumMethods(Chain.ETHEREUM__MAINNET)
    private val head = mock<Head> {
        on { getCurrentHeight() } doReturn 0x100L
    }

    @Test
    fun `eth_blockNumber is answered from the head`() {
        val reader = EthereumLocalReader(mock(), methods, head)

        // a client call always carries a filter built for its method
        val filter = Selector.UpstreamFilter(Selector.Sort.default, Selector.Builder().forMethod("eth_blockNumber").build())
        StepVerifier.create(reader.read(ChainRequest("eth_blockNumber", ListParams(), filter)))
            .assertNext { assertEquals("\"0x100\"", String(it.getResult())) }
            .verifyComplete()
    }

    @Test
    fun `block by number is answered from the cache`() {
        val json = """{"number":"0xff","hash":"0x${"a".repeat(64)}","parentHash":"0x${"c".repeat(64)}","timestamp":"0x1","difficulty":"0x0","transactions":["0x${"b".repeat(64)}"]}"""
        val caching = mock<EthereumCachingReader> {
            on { cachedBlockByHeight(0xff) } doReturn Mono.just(BlockContainer.fromEthereumJson(json.toByteArray(), "up"))
        }
        val reader = EthereumLocalReader(caching, methods, head)

        StepVerifier.create(reader.read(ChainRequest("eth_getBlockByNumber", ListParams("0xff", false))))
            .assertNext { assertEquals(json, String(it.getResult())) }
            .verifyComplete()
    }

    @Test
    fun `a cache miss and blocks above the head go to an upstream`() {
        val caching = mock<EthereumCachingReader> {
            on { cachedBlockByHeight(any()) } doReturn Mono.empty()
        }
        val reader = EthereumLocalReader(caching, methods, head)

        StepVerifier.create(reader.read(ChainRequest("eth_getBlockByNumber", ListParams("0xff", false))))
            .verifyComplete()
        StepVerifier.create(reader.read(ChainRequest("eth_getBlockByNumber", ListParams("0x101", false))))
            .verifyComplete()
        assertNull(reader.cacheOnlyRequests(ChainRequest("eth_getBlockByNumber", ListParams("0xff", true))))
        verify(caching, never()).cachedBlockByHeight(0x101)
    }

    @Test
    fun `follow head mirrors its target`() {
        val follow = FollowHead()
        assertNull(follow.getCurrentHeight())

        follow.follow(head)

        assertEquals(0x100L, follow.getCurrentHeight())
        StepVerifier.create(follow.headLiveness()).verifyComplete()
        StepVerifier.create(follow.getFlux().take(Duration.ofMillis(10))).expectComplete()
    }
}
