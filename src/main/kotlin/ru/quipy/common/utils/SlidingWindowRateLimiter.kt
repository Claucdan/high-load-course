package ru.quipy.common.utils

import kotlinx.coroutines.delay
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withTimeoutOrNull
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.time.Duration.Companion.nanoseconds

class SlidingWindowRateLimiter(
    private val rate: Long,
    window: Duration,
    private val nanoTime: () -> Long = System::nanoTime,
) : RateLimiter {
    private val windowNanos = window.toNanos()
    private val lock = ReentrantLock(true)
    private val asyncWaiters = Mutex()
    private val requests = ArrayDeque<Long>()

    init {
        require(rate > 0)
        require(windowNanos > 0)
    }

    override fun tick(): Boolean {
        if (!lock.tryLock()) return false
        try {
            return acquirePermit()
        } finally {
            lock.unlock()
        }
    }

    fun tickBlocking(timeout: Duration = Duration.ofMinutes(30)): Boolean {
        val timeoutNanos = timeout.toNanos().coerceAtLeast(0)
        val deadline = System.nanoTime() + timeoutNanos
        if (!lock.tryLock(timeoutNanos, TimeUnit.NANOSECONDS)) return false
        try {
            while (!acquirePermit()) {
                val remaining = deadline - System.nanoTime()
                if (remaining <= 0) return false
                val waitNanos = windowNanos - (nanoTime() - requests.first())
                TimeUnit.NANOSECONDS.sleep(minOf(waitNanos.coerceAtLeast(1), remaining))
            }
            return true
        } finally {
            lock.unlock()
        }
    }

    suspend fun awaitPermit(timeout: Duration): Boolean {
        val timeoutNanos = timeout.toNanos()
        val deadline = System.nanoTime() + timeoutNanos
        return withTimeoutOrNull(timeoutNanos.nanoseconds) {
            asyncWaiters.lock()
            try {
                awaitPermitBefore(deadline)
            } finally {
                asyncWaiters.unlock()
            }
        } ?: false
    }

    private suspend fun awaitPermitBefore(deadline: Long): Boolean {
        while (true) {
            val waitNanos =
                lock.withLock {
                    if (System.nanoTime() >= deadline) return false
                    if (acquirePermit()) return true
                    windowNanos - (nanoTime() - requests.first())
                }
            val remaining = deadline - System.nanoTime()
            if (remaining <= 0) return false
            delay(minOf(waitNanos.coerceAtLeast(1), remaining).nanoseconds)
        }
    }

    private fun acquirePermit(): Boolean {
        val now = nanoTime()
        while (requests.isNotEmpty() && now - requests.first() >= windowNanos) {
            requests.removeFirst()
        }
        if (requests.size >= rate) return false
        requests.addLast(now)
        return true
    }
}
