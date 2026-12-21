package io.emeraldpay.dshackle.upstream.generic

import io.emeraldpay.dshackle.Chain
import io.emeraldpay.dshackle.config.ChainsConfig
import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.emeraldpay.dshackle.foundation.ChainOptions
import io.emeraldpay.dshackle.startup.QuorumForLabels
import io.emeraldpay.dshackle.upstream.BlockValidator
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.HttpFactory
import io.emeraldpay.dshackle.upstream.HttpReader
import io.emeraldpay.dshackle.upstream.calls.DefaultEthereumMethods
import io.emeraldpay.dshackle.upstream.ethereum.EthereumChainSpecific
import io.emeraldpay.dshackle.upstream.forkchoice.MostWorkForkChoice
import io.emeraldpay.dshackle.upstream.generic.connectors.GenericConnectorFactory
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import reactor.core.publisher.Mono
import reactor.core.scheduler.Schedulers
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier

class PassiveUpstreamTest {

    private class CountingReader(val calls: AtomicInteger) : HttpReader() {
        override fun internalRead(key: ChainRequest): Mono<ChainResponse> {
            calls.incrementAndGet()
            return Mono.error(RuntimeException("no node"))
        }
    }

    private fun upstream(passive: Boolean, calls: AtomicInteger): GenericUpstream {
        val httpFactory = object : HttpFactory {
            override fun create(id: String?, chain: Chain, timeout: Duration): HttpReader = CountingReader(calls)
        }
        val connectorFactory = GenericConnectorFactory(
            GenericConnectorFactory.ConnectorMode.RPC_ONLY,
            null,
            httpFactory,
            MostWorkForkChoice(),
            BlockValidator.ALWAYS_VALID,
            Schedulers.boundedElastic(),
            Schedulers.boundedElastic(),
            Schedulers.boundedElastic(),
            Duration.ofSeconds(1),
        )
        val options = ChainOptions.PartialOptions().also { it.passive = passive }.buildOptions()
        val cs = EthereumChainSpecific
        return GenericUpstream(
            "test",
            Chain.ETHEREUM__MAINNET,
            1,
            options,
            UpstreamsConfig.UpstreamRole.PRIMARY,
            DefaultEthereumMethods(Chain.ETHEREUM__MAINNET),
            QuorumForLabels.QuorumItem.empty(),
            ChainsConfig.ChainConfig.default(),
            connectorFactory,
            cs::validator,
            cs::upstreamSettingsDetector,
            cs::lowerBoundService,
            cs::finalizationDetectorBuilder,
            Supplier { null },
            null,
        )
    }

    @Test
    fun `passive upstream sends no requests of its own`() {
        val passiveCalls = AtomicInteger()
        val activeCalls = AtomicInteger()
        val passive = upstream(true, passiveCalls)
        val active = upstream(false, activeCalls)

        try {
            passive.start()
            active.start()
            Thread.sleep(3_000)
        } finally {
            passive.stop()
            active.stop()
        }

        assertEquals(0, passiveCalls.get())
        assertTrue(activeCalls.get() > 0, "control upstream must make calls")
    }
}
