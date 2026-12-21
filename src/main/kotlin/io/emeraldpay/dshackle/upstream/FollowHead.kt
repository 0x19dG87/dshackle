package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.data.BlockContainer
import io.emeraldpay.dshackle.upstream.ethereum.HeadLivenessState
import reactor.core.publisher.Flux
import java.util.concurrent.atomic.AtomicReference

/**
 * Head of a passive upstream: makes no requests and mirrors the head it's set to follow (the chain head),
 * so the upstream is never lagging and is selected by height like the upstreams that feed that head.
 */
class FollowHead : Head {
    private val target = AtomicReference<Head?>()

    fun follow(head: Head) {
        target.set(head)
    }

    override fun getFlux(): Flux<BlockContainer> =
        Flux.defer { target.get()?.getFlux() ?: Flux.empty() }

    override fun onBeforeBlock(handler: Runnable) {
    }

    override fun getCurrentHeight(): Long? = target.get()?.getCurrentHeight()

    override fun getCurrentSlotHeight(): Long? = target.get()?.getCurrentSlotHeight()

    override fun start() {
    }

    override fun stop() {
    }

    override fun onSyncingNode(isSyncing: Boolean) {
    }

    override fun headLiveness(): Flux<HeadLivenessState> = Flux.empty()

    override fun getCurrent(): BlockContainer? = target.get()?.getCurrent()
}
