package io.emeraldpay.dshackle.upstream

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong

/**
 * Permits spaced evenly: one every `1s / maxRps`, with up to one second's budget at once after the upstream was idle
 * (GCRA, a token bucket kept as one time). A request short of a permit can reserve the next free one and wait
 * just until then, so waiting requests go one by one at the upstream's rate, not all at the start of a second.
 *
 * At most `maxRps` permits are given in a second after an idle time, and `maxRps` a second under a steady load.
 */
class UpstreamRateLimiter(
    private val maxRps: Int,
    // monotonic nanoseconds
    private val clock: () -> Long = System::nanoTime,
) {

    private val interval = TimeUnit.SECONDS.toNanos(1) / maxRps

    // how far ahead a permit may be given: one second's budget, less the permit itself
    private val burst = TimeUnit.SECONDS.toNanos(1) - interval

    // the time at which the permits given so far would be used up at the even rate; never before "now"
    private val tat = AtomicLong(Long.MIN_VALUE)

    fun tryAcquire(): Boolean = reserve(0) != null

    /**
     * Takes the next free permit if it's free within [maxDelayNanos].
     *
     * @return nanoseconds until the permit can be used, 0 when it can be used now; null if none is free in time
     */
    fun reserve(maxDelayNanos: Long): Long? {
        while (true) {
            val now = clock()
            val current = tat.get()
            val next = maxOf(current, now) + interval
            val delay = maxOf(0L, next - now - burst - interval)
            if (delay > maxDelayNanos) {
                return null
            }
            if (tat.compareAndSet(current, next)) {
                return delay
            }
        }
    }

    /**
     * Nanoseconds until a permit is free, 0 when one is free now.
     */
    fun nextFree(): Long {
        val now = clock()
        return maxOf(0L, maxOf(tat.get(), now) - now - burst)
    }

    /**
     * Gives back a permit taken or reserved for a call that was not sent. A permit of the past no longer counts.
     */
    fun release() {
        while (true) {
            val now = clock()
            val current = tat.get()
            if (current <= now) {
                return
            }
            if (tat.compareAndSet(current, maxOf(current - interval, now))) {
                return
            }
        }
    }

    companion object {
        fun create(maxRps: Int?): UpstreamRateLimiter? =
            if (maxRps != null && maxRps > 0) UpstreamRateLimiter(maxRps) else null

        private fun limiters(up: Upstream): List<UpstreamRateLimiter> {
            val status = up.getStatus()
            val statusLimiter = if (status == UpstreamAvailability.SYNCING) {
                up.getSyncRateLimiter()
            } else if (status == UpstreamAvailability.LAGGING) {
                up.getLaggingRateLimiter()
            } else {
                null
            }
            return listOfNotNull(statusLimiter, up.getRateLimiter())
        }

        /**
         * Takes the permits a call to the upstream needs now: the one for its status (syncing, lagging)
         * and the general one. Either both are taken or none.
         *
         * @return the limiters a permit was taken from, to give back if the call is not sent; null if one is missing
         */
        fun acquire(up: Upstream): List<UpstreamRateLimiter>? = reserve(up, 0)?.limiters

        /**
         * Nanoseconds until the upstream has the permits a call needs.
         */
        fun nextFree(up: Upstream): Long = limiters(up).maxOfOrNull { it.nextFree() } ?: 0L

        /**
         * Reserves the permits a call to the upstream needs, if they are free within [maxDelayNanos].
         * Either all are reserved or none.
         */
        fun reserve(up: Upstream, maxDelayNanos: Long): Reservation? {
            val all = limiters(up)
            val taken = ArrayList<UpstreamRateLimiter>(all.size)
            var delay = 0L
            for (limiter in all) {
                val d = limiter.reserve(maxDelayNanos)
                if (d == null) {
                    taken.forEach { it.release() }
                    return null
                }
                taken.add(limiter)
                delay = maxOf(delay, d)
            }
            return Reservation(taken, delay)
        }
    }

    /**
     * Permits reserved for one call, usable after [delayNanos].
     */
    class Reservation(val limiters: List<UpstreamRateLimiter>, val delayNanos: Long) {
        fun release() = limiters.forEach { it.release() }
    }
}
