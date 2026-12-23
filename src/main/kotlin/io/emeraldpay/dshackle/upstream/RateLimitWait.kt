package io.emeraldpay.dshackle.upstream

import io.emeraldpay.dshackle.Chain
import io.micrometer.core.instrument.Counter
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.Metrics
import io.micrometer.core.instrument.Tag
import io.micrometer.core.instrument.Timer
import reactor.core.scheduler.Scheduler
import reactor.core.scheduler.Schedulers
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * When a request finds every upstream it could use without a free per-second permit, it waits for the next
 * one-second window instead of failing, for at most [limit] in total.
 */
object RateLimitWait {

    val DEFAULT_LIMIT: Duration = Duration.ofSeconds(5)

    // a burst of a few hundred requests above the capacity of a chain waits at once; each holds only
    // its request state and the client connection
    const val DEFAULT_MAX_WAITING = 1000

    // waiting requests wake spread over this time after the window starts, not all at once
    private const val JITTER_MS = 100L

    @Volatile
    var limit: Duration = DEFAULT_LIMIT
        private set

    @Volatile
    var maxWaiting: Int = DEFAULT_MAX_WAITING
        private set

    // the timer and the clocks are replaced only by tests
    @Volatile
    var scheduler: Scheduler = Schedulers.parallel()

    // the rate limiter windows follow wall-clock seconds
    @Volatile
    var wallClock: () -> Long = System::currentTimeMillis

    // the limit on the total wait is kept with a monotonic clock, a wall-clock step can't stretch it
    @Volatile
    var monotonicNanos: () -> Long = System::nanoTime

    @Volatile
    var jitter: () -> Long = { ThreadLocalRandom.current().nextLong(JITTER_MS + 1) }

    private val monitoring = ConcurrentHashMap<Chain, Monitoring>()

    fun configure(limit: Duration?, maxWaiting: Int?) {
        this.limit = limit?.takeIf { !it.isNegative } ?: DEFAULT_LIMIT
        this.maxWaiting = maxWaiting?.takeIf { it >= 0 } ?: DEFAULT_MAX_WAITING
    }

    fun reset() {
        configure(null, null)
        scheduler = Schedulers.parallel()
        wallClock = System::currentTimeMillis
        monotonicNanos = System::nanoTime
        jitter = { ThreadLocalRandom.current().nextLong(JITTER_MS + 1) }
    }

    fun waiting(chain: Chain): Int = monitoring(chain).active.get()

    private fun monitoring(chain: Chain): Monitoring = monitoring.computeIfAbsent(chain) { Monitoring(it) }

    /**
     * The waits of one request.
     */
    class Request(private val chain: Chain) {
        // time spent in waits only: the calls to upstreams between them don't count
        private var waited = 0L
        private var waitStart: Long? = null
        private var expired = false

        fun canWait(): Boolean = !expired && waited < limit.toNanos()

        /**
         * @return how long to wait before the next try, or null when the request can't wait any longer
         */
        fun next(): Duration? {
            val limitNanos = limit.toNanos()
            if (limitNanos <= 0 || expired) {
                return null
            }
            val m = monitoring(chain)
            val remaining = limitNanos - waited
            if (remaining <= 0) {
                expired = true
                m.expired.increment()
                return null
            }
            if (m.active.incrementAndGet() > maxWaiting) {
                m.active.decrementAndGet()
                m.rejected.increment()
                return null
            }
            if (waited == 0L) {
                m.requests.increment()
            }
            waitStart = monotonicNanos()
            val untilNextWindow = 1000 - Math.floorMod(wallClock(), 1000L) + jitter()
            return Duration.ofNanos(minOf(TimeUnit.MILLISECONDS.toNanos(untilNextWindow), remaining))
        }

        /**
         * The wait that [next] allowed is over, or was cancelled.
         */
        fun woke() {
            val start = waitStart ?: return
            waitStart = null
            // at least 1ns, so a request that waited is told apart from one that didn't
            waited += maxOf(1L, monotonicNanos() - start)
            monitoring(chain).active.decrementAndGet()
        }

        fun finish() {
            woke()
            if (waited > 0) {
                monitoring(chain).duration.record(waited, TimeUnit.NANOSECONDS)
            }
        }
    }

    class Monitoring(chain: Chain) {
        private val tags = listOf(Tag.of("chain", chain.chainCode))
        val active = AtomicInteger(0)

        val requests: Counter = Counter.builder("select.wait.requests")
            .description("Requests that waited for a rate limit window")
            .tags(tags)
            .register(Metrics.globalRegistry)
        val expired: Counter = Counter.builder("select.wait.expired")
            .description("Requests that waited for a rate limit window until the time limit and gave up")
            .tags(tags)
            .register(Metrics.globalRegistry)
        val rejected: Counter = Counter.builder("select.wait.rejected")
            .description("Requests that could not wait for a rate limit window because too many were waiting")
            .tags(tags)
            .register(Metrics.globalRegistry)
        val duration: Timer = Timer.builder("select.wait.duration")
            .description("Time a request spent from its first wait for a rate limit window to its end")
            .tags(tags)
            .register(Metrics.globalRegistry)

        init {
            Gauge.builder("select.wait.active", active) { it.get().toDouble() }
                .description("Requests waiting for a rate limit window now")
                .tags(tags)
                .register(Metrics.globalRegistry)
        }
    }
}
