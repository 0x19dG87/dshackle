package io.emeraldpay.dshackle.upstream

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class UpstreamRateLimiterTest {

    private val ms = 1_000_000L

    // System.nanoTime may be negative
    private var now = -5_000 * ms

    private fun limiter(rps: Int) = UpstreamRateLimiter(rps) { now }

    @Test
    fun `a second's budget at once after idle`() {
        val l = limiter(10)
        repeat(10) { assertTrue(l.tryAcquire(), "permit $it") }
        assertFalse(l.tryAcquire())
    }

    @Test
    fun `then one permit per interval`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        assertEquals(100 * ms, l.nextFree())
        now += 99 * ms
        assertFalse(l.tryAcquire())
        now += 1 * ms
        assertTrue(l.tryAcquire())
        assertFalse(l.tryAcquire())
        now += 100 * ms
        assertTrue(l.tryAcquire())
    }

    @Test
    fun `steady load gets the rate, not bursts`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        var given = 0
        // 3 seconds in 1ms steps, taking whatever is free
        repeat(3_000) {
            now += ms
            while (l.tryAcquire()) given++
        }
        assertEquals(30, given)
    }

    @Test
    fun `budget comes back with idle time, up to one second's worth`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        now += 300 * ms
        repeat(3) { assertTrue(l.tryAcquire()) }
        assertFalse(l.tryAcquire())
        now += 60_000 * ms
        repeat(10) { assertTrue(l.tryAcquire()) }
        assertFalse(l.tryAcquire())
    }

    @Test
    fun `reservations queue one interval apart`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        assertEquals(100 * ms, l.reserve(Long.MAX_VALUE))
        assertEquals(200 * ms, l.reserve(Long.MAX_VALUE))
        assertEquals(300 * ms, l.reserve(Long.MAX_VALUE))
        // a free permit for others only after the reserved ones
        assertEquals(400 * ms, l.nextFree())
    }

    @Test
    fun `reservation beyond the limit takes nothing`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        assertNull(l.reserve(99 * ms))
        assertEquals(100 * ms, l.nextFree())
    }

    @Test
    fun `release gives back the last permit`() {
        val l = limiter(10)
        repeat(10) { l.tryAcquire() }
        l.reserve(Long.MAX_VALUE)
        assertEquals(200 * ms, l.nextFree())
        l.release()
        assertEquals(100 * ms, l.nextFree())
        l.release()
        assertTrue(l.tryAcquire())
    }

    @Test
    fun `release of a past permit gives nothing extra`() {
        val l = limiter(1)
        assertTrue(l.tryAcquire())
        now += 5_000 * ms
        l.release()
        assertTrue(l.tryAcquire())
        assertFalse(l.tryAcquire())
    }
}
