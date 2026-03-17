import com.woutwerkman.ExecutionAligner
import com.woutwerkman.joroutines.unpark
import com.woutwerkman.withExecutionAlignment
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.Collections
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds
import kotlin.time.measureTime

internal interface DeadlockDetectionScope: JoroutineScope {
    fun awaitDeadlock()

    context(aligner: ExecutionAligner)
    fun awaitDeadlock(): Unit = aligner.consideringBlocked { awaitDeadlockWithoutContext() }
}

private fun DeadlockDetectionScope.awaitDeadlockWithoutContext() = awaitDeadlock()

/**
 * Because of the limited operations the JVM currently exposes,
 * this IS NOT and CANNOT be a reliable deadlock detection mechanism.
 */
internal fun <T> withDeadlockDetection(block: DeadlockDetectionScope.() -> T): T {
    val previousFactory = threadFactoryValue.orElse(Thread.ofVirtual().factory())
    val currentThreads = Collections.newSetFromMap(ConcurrentHashMap<Thread, Boolean>())
    currentThreads.add(Thread.currentThread())
    var result: Any? = Initial
    ScopedValue.where(threadFactoryValue, ThreadFactory { runnable ->
        var thread: Thread? = null
        thread = previousFactory.newThread {
            try {
                runnable.run()
            } finally {
                currentThreads.remove(thread)
            }
        }
        currentThreads.add(thread)
        thread
    }).run {
        result = joroutineScope { scope ->
            block(object: DeadlockDetectionScope, JoroutineScope by scope {
                override fun awaitDeadlock() {
                    while (true) {
                        val currentThread = Thread.currentThread()
                        val observedSize = currentThreads.size
                        if (itCurrentlyLooksLikeADeadlock(currentThread)) {
                            if (observedSize == 2) return // There can be no race condition in this case. This is the only 100% confident result we can have.
                            fun checkIfItStillHolds(): Boolean {
                                yieldInterruptible()
                                return observedSize == currentThreads.size && itCurrentlyLooksLikeADeadlock(currentThread)
                            }
                            /**
                             * The probability that we observe a race condition 50 times in a row is extremely unlike.
                             * Why 50? Good question, I just took that number out of my ass when trying to run
                             * [DeadlockDetectionTest.`stress test waiting race condition`],
                             * with 50 I wasn't able to reproduce a single failure in minutes of running the test.
                             * With 25, it was about a 1/2 chance for me to fail.
                             */
                            if ((0..50).all { checkIfItStillHolds() }) return
                        }
                        yieldInterruptible()
                    }
                }

                private fun yieldInterruptible() {
                    Thread.yield()
                    if (Thread.currentThread().isInterrupted) throw InterruptedException()
                }

                private fun itCurrentlyLooksLikeADeadlock(currentThread: Thread): Boolean = currentThreads.all {
                    it == currentThread || when (it.state) {
                        Thread.State.NEW,
                        Thread.State.RUNNABLE,
                        Thread.State.TIMED_WAITING,
                        Thread.State.TERMINATED -> false
                        Thread.State.BLOCKED,
                        Thread.State.WAITING -> true
                    }
                }
            })
        }
    }
    if (result === Initial) throw IllegalStateException()
    @Suppress("UNCHECKED_CAST")
    return result as T
}

internal class DeadlockDetectionTest {
    @Test
    fun `works from only branch`() {
        withTimeout(100) {
            withDeadlockDetection {
                awaitDeadlock()
            }
        }
    }

    @Test
    fun `works when sibling is blocked`() {
        withTimeout(1000) {
            withDeadlockDetection {
                val task = launch {
                    awaitInterruption()
                }
                awaitDeadlock()
                task.cancel()
            }
        }
    }

    @Test
    fun `can be called from different thread`() {
        withTimeout(100) {
            withDeadlockDetection {
                val result = CompletableFuture<Unit>()
                launch {
                    awaitDeadlock()
                    result.complete(Unit)
                }
                result.get()
            }
        }
    }

    @Test
    fun `halt detection triggers when awaitDeadlock is used with ExecutionAligner context`() {
        val elapsed = measureTime {
            assertThrows<Throwable> {
                withDeadlockDetection {
                    withExecutionAlignment(2.seconds) {
                        launch { align("foo") }
                        awaitDeadlock()
                    }
                }
            }
        }
        assert(elapsed < 1.seconds) { "Halt should be detected quickly, not after timeout. Took ${elapsed}ms" }
    }

    @Test
    fun `stress test waiting race condition`() {
        // This test is technically not reliable, but it seems stable enough on my machine rn
        val reps = 200000
        (0..10)
            .map { _ ->
                var falsePositiveDeadlockDetectionCount = 0
                try {
                    joroutineScope {
                        withDeadlockDetection {
                            launch {
                                // Two coroutines will alternatingly park to increment the counter
                                // The deadlock detection can read both as waiting in case it reads just
                                // in between they swap waiting states. Meaning it would detect a false positive
                                // This will determine very roughly how likely it is to happen.
                                joroutineScope {
                                    // Don't use lock or synchronized, it's too well optimized by JIT.
                                    // Instead we have this manual solution.
                                    val done = Any()
                                    val alternatingParkState = AtomicReference<Any?>(null)
                                    repeat(2) {
                                        launch {
                                            repeat(reps) {
                                                val ourThread = Thread.currentThread()
                                                val lastState = alternatingParkState.getAndUpdate { ourThread }
                                                when {
                                                    lastState is Thread -> lastState.unpark()
                                                    lastState === done -> return@launch
                                                    else -> { /* Do nothing when it's null */ }
                                                }
                                                while (true) {
                                                    LockSupport.park()
                                                    if (Thread.currentThread().isInterrupted) throw InterruptedException()
                                                    if (alternatingParkState.get() != ourThread) break
                                                }
                                            }
                                            (alternatingParkState.getAndUpdate { done } as? Thread)?.unpark()
                                        }
                                    }
                                }
                                error("Control flow exception. This will cancel awaitDeadlock")
                            }
                            while (true) {
                                awaitDeadlock()
                                falsePositiveDeadlockDetectionCount++
                            }
                        }
                    }
                } catch (i: InterruptedException) {
                    throw i
                } catch (_: Throwable) {
                    // Ignore
                }
                falsePositiveDeadlockDetectionCount
            }
            .sum()
            .also { totalFalsePositiveDeadlockDetectionCount ->
                assertEquals(0, totalFalsePositiveDeadlockDetectionCount)
            }
    }
}