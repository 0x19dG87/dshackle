package io.emeraldpay.dshackle.upstream

import java.util.concurrent.atomic.AtomicLong

class UpstreamRateLimiter(
    private val maxRps: Int,
    private val clock: () -> Long = System::currentTimeMillis,
) {

    // Packs (epochSecond << 32 | count) into a single AtomicLong for lock-free CAS updates.
    // epochSecond fits in 32 unsigned bits until year 2106.
    private val state = AtomicLong(0L)

    fun tryAcquire(): Boolean {
        val nowSec = clock() / 1000
        while (true) {
            val current = state.get()
            val windowSec = current ushr 32
            val count = current and 0xFFFFFFFFL
            if (windowSec != nowSec) {
                // New second: reset window and grant this request
                if (state.compareAndSet(current, (nowSec shl 32) or 1L)) return true
                // CAS lost — another thread updated concurrently, retry
            } else if (count < maxRps) {
                if (state.compareAndSet(current, (windowSec shl 32) or (count + 1L))) return true
            } else {
                return false
            }
        }
    }

    /**
     * Gives back a permit taken for a call that was not sent. Only a permit of the current window
     * can be given back: once the window has moved on, the old one no longer counts.
     */
    fun release() {
        val nowSec = clock() / 1000
        while (true) {
            val current = state.get()
            val windowSec = current ushr 32
            val count = current and 0xFFFFFFFFL
            if (windowSec != nowSec || count == 0L) return
            if (state.compareAndSet(current, (windowSec shl 32) or (count - 1L))) return
        }
    }

    companion object {
        fun create(maxRps: Int?): UpstreamRateLimiter? =
            if (maxRps != null && maxRps > 0) UpstreamRateLimiter(maxRps) else null

        /**
         * Takes the per-second permits a call to the upstream needs now: the one for its status (syncing, lagging)
         * and the general one. Either both are taken or none.
         *
         * @return the limiters a permit was taken from, to give back if the call is not sent; null if one is missing
         */
        fun acquire(up: Upstream): List<UpstreamRateLimiter>? {
            val status = up.getStatus()
            val statusLimiter = if (status == UpstreamAvailability.SYNCING) {
                up.getSyncRateLimiter()
            } else if (status == UpstreamAvailability.LAGGING) {
                up.getLaggingRateLimiter()
            } else {
                null
            }
            if (statusLimiter != null && !statusLimiter.tryAcquire()) {
                return null
            }
            val limiter = up.getRateLimiter()
            if (limiter != null && !limiter.tryAcquire()) {
                statusLimiter?.release()
                return null
            }
            return listOfNotNull(statusLimiter, limiter)
        }
    }
}
