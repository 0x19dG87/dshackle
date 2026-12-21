package io.emeraldpay.dshackle.reader

import io.emeraldpay.dshackle.config.UpstreamsConfig
import io.emeraldpay.dshackle.quorum.BroadcastQuorum
import io.emeraldpay.dshackle.upstream.ChainException
import io.emeraldpay.dshackle.upstream.ChainRequest
import io.emeraldpay.dshackle.upstream.ChainResponse
import io.emeraldpay.dshackle.upstream.Selector
import io.emeraldpay.dshackle.upstream.Upstream
import io.emeraldpay.dshackle.upstream.calls.DirectCallMethods
import io.emeraldpay.dshackle.upstream.rpcclient.ListParams
import io.emeraldpay.dshackle.upstream.signature.DisabledSigner
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.mock
import reactor.core.publisher.Mono
import reactor.test.StepVerifier
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class BroadcastTargetsTest {

    private val request = ChainRequest("eth_sendRawTransaction", ListParams("0x1"))
    private val calls = ConcurrentHashMap.newKeySet<String>()

    private fun upstream(
        id: String,
        role: UpstreamsConfig.UpstreamRole = UpstreamsConfig.UpstreamRole.PRIMARY,
        provider: String? = null,
        answer: Mono<ChainResponse> = Mono.just(ChainResponse("\"0xabc\"".toByteArray(), null)),
    ): Upstream {
        val reader = object : ChainReader {
            override fun read(key: ChainRequest): Mono<ChainResponse> = Mono.defer {
                calls.add(id)
                answer
            }
        }
        val labels = provider?.let { listOf(UpstreamsConfig.Labels.fromMap(mapOf("provider" to it))) } ?: emptyList()
        return mock {
            on { isAvailable() } doReturn true
            on { getId() } doReturn id
            on { getRole() } doReturn role
            on { getLabels() } doReturn labels
            on { getMethods() } doReturn DirectCallMethods(listOf("eth_sendRawTransaction"))
            on { getIngressReader() } doReturn reader
        }
    }

    private fun reader(vararg upstreams: Upstream) =
        BroadcastReader(upstreams.toList(), Selector.empty, DisabledSigner(), BroadcastQuorum())

    private fun error() = Mono.error<ChainResponse>(ChainException(1, "rejected"))

    @Test
    fun `fallback upstreams get the call only when the others fail`() {
        StepVerifier.create(reader(upstream("main"), upstream("fb", UpstreamsConfig.UpstreamRole.FALLBACK)).read(request))
            .expectNextCount(1)
            .verifyComplete()
        assertEquals(setOf("main"), calls)

        calls.clear()
        StepVerifier.create(
            reader(upstream("main", answer = error()), upstream("fb", UpstreamsConfig.UpstreamRole.FALLBACK)).read(request),
        )
            .expectNextCount(1)
            .verifyComplete()
        assertEquals(setOf("main", "fb"), calls)
    }

    @Test
    fun `one key per provider`() {
        StepVerifier.create(
            reader(
                upstream("own"),
                upstream("a1", provider = "a"),
                upstream("a2", provider = "a"),
                upstream("a3", provider = "a"),
                upstream("b1", provider = "b"),
            ).read(request),
        )
            .expectNextCount(1)
            .verifyComplete()

        Thread.sleep(100)
        assertEquals(3, calls.size)
        assertTrue(calls.containsAll(setOf("own", "b1")))
        assertEquals(1, calls.count { it.startsWith("a") })
    }

    @Test
    fun `replies on the first success while slower calls finish`() {
        val slowDone = CountDownLatch(1)
        val slow = upstream(
            "slow",
            answer = Mono.delay(Duration.ofMillis(500))
                .map { ChainResponse("\"0xabc\"".toByteArray(), null) }
                .doOnNext { slowDone.countDown() },
        )

        StepVerifier.create(reader(upstream("fast"), slow).read(request))
            .expectNextCount(1)
            .expectComplete()
            .verify(Duration.ofMillis(300))

        assertTrue(slowDone.await(2, TimeUnit.SECONDS), "the slow call must not be cancelled")
    }
}
