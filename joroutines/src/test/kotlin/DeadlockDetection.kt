import com.woutwerkman.ExecutionAligner
import com.woutwerkman.withExecutionAlignment
import org.junit.jupiter.api.Test
import java.util.Collections
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadFactory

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
                            Thread.yield()
                            if (observedSize == currentThreads.size && itCurrentlyLooksLikeADeadlock(currentThread)) {
                                Thread.yield()
                                // Yeah... I hope no one sees this :p
                                // But it's my best effort to have a decently confident guess of a deadlock
                                if (observedSize == currentThreads.size && itCurrentlyLooksLikeADeadlock(currentThread)) return
                            }
                        }
                    }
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
    fun `works with execution aligner`() {
        withTimeout(100) {
            withDeadlockDetection {
                withExecutionAlignment {
                    val task = launch {
                        align("foo")
                    }
                    val task2 = launch {
                        align("bar")
                    }
                    awaitDeadlock()
                    align("foo")
                    align("bar")
                }
            }
        }
    }
}