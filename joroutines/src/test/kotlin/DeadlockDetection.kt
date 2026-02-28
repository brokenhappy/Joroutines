import java.util.Collections
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ThreadFactory

interface DeadlockDetectionScope: JoroutineScope {
    fun awaitDeadlock()
}

/**
 * Because of the limited operations the JVM currently exposes,
 * this IS NOT and CANNOT be a reliable deadlock detection mechanism.
 */
fun <T> withDeadlockDetection(block: DeadlockDetectionScope.() -> T): T {
    val previousFactory = threadFactoryValue.orElse(Thread.ofVirtual().factory())
    val currentThreads = Collections.newSetFromMap(ConcurrentHashMap<Thread, Boolean>())
    var result: Any? = Initial
    ScopedValue.where(threadFactoryValue, ThreadFactory { runnable ->
        var thread: Thread? = null
        thread = previousFactory.newThread({
            runnable.run()
            currentThreads.remove(thread)
        })
        currentThreads.add(thread)
        thread
    }).run {
        result = joroutineScope { scope ->
            block(object: DeadlockDetectionScope, JoroutineScope by scope {
                override fun awaitDeadlock() {
                    while (true) {
                        val observedSize = currentThreads.size
                        if (itCurrentlyLookLikeADeadlock()) {
                            Thread.yield()
                            if (observedSize == currentThreads.size && itCurrentlyLookLikeADeadlock()) {
                                Thread.yield()
                                // Yeah... I hope noone sees this :p
                                // But it's my best effort to have a decently confident guess of a deadlock
                                if (observedSize == currentThreads.size && itCurrentlyLookLikeADeadlock()) return
                            }
                        }
                    }
                }

                private fun itCurrentlyLookLikeADeadlock(): Boolean = currentThreads.all {
                    when (it.state) {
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