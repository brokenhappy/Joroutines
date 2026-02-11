import java.util.concurrent.CountDownLatch
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class CancellationTest {
    @Test
    fun `close cancels running task`() {
        val taskStarted = CountDownLatch(1)
        val taskInterrupted = AtomicBoolean(false)

        joroutineScope {
            val task = launch {
                taskStarted.countDown()
                try {
                    sleep(10_000)
                } catch (e: InterruptedException) {
                    taskInterrupted.set(true)
                }
            }

            assertTrue(taskStarted.await(1, TimeUnit.SECONDS), "Task should have started")
            task.cancel()
            sleep(100)

            assertTrue(taskInterrupted.get(), "Task should have been interrupted")
        }
    }

    @Test
    fun `close cancels nested child tasks`() {
        val childStarted = CountDownLatch(1)
        val childInterrupted = AtomicBoolean(false)
        val parentInterrupted = AtomicBoolean(false)

        joroutineScope {
            val task = launch {
                launch {
                    childStarted.countDown()
                    try {
                        sleep(10_000)
                    } catch (e: InterruptedException) {
                        childInterrupted.set(true)
                        throw e
                    }
                }
                try {
                    sleep(10_000)
                } catch (e: InterruptedException) {
                    parentInterrupted.set(true)
                    throw e
                }
            }

            assertTrue(childStarted.await(1, TimeUnit.SECONDS), "Child task should have started")
            task.cancel()
            sleep(200)
        }

        assertTrue(parentInterrupted.get(), "Parent task should have been interrupted")
        assertTrue(childInterrupted.get(), "Child task should have been interrupted")
    }

    @Test
    fun `close before task starts prevents execution`() {
        val taskStarted = AtomicBoolean(false)
        val gate = Semaphore(0)

        joroutineScope {
            val task = launch {
                gate.acquire() // Block until released
                taskStarted.set(true)
            }

            // Close immediately before task can start
            task.cancel()
            gate.release() // Allow task to proceed if it wasn't cancelled

            sleep(100)
        }

        assertFalse(taskStarted.get(), "Task should not have executed after close")
    }

    @Test
    fun `close cancels async task`() {
        val taskInterrupted = AtomicBoolean(false)
        val taskStarted = CountDownLatch(1)

        joroutineScope {
            val deferred = async {
                taskStarted.countDown()
                try {
                    sleep(10_000)
                    42
                } catch (e: InterruptedException) {
                    taskInterrupted.set(true)
                    -1
                }
            }

            assertTrue(taskStarted.await(1, TimeUnit.SECONDS))
            deferred.cancel()
            sleep(100)

            assertTrue(taskInterrupted.get(), "Async task should have been interrupted")
        }
    }

    @Test
    fun `cancelled async await throws CancellationException`() {
        val taskStarted = CountDownLatch(1)
        var caughtCancellation = false

        joroutineScope {
            val deferred = async {
                taskStarted.countDown()
                try {
                    sleep(10_000)
                    42
                } catch (e: InterruptedException) {
                    -1
                }
            }

            assertTrue(taskStarted.await(1, TimeUnit.SECONDS))
            deferred.cancel()

            try {
                deferred.await()
            } catch (e: java.util.concurrent.CancellationException) {
                caughtCancellation = true
            }
        }

        assertTrue(caughtCancellation, "await() should throw CancellationException after close()")
    }

    @Test
    fun `close multiple concurrent tasks`() {
        val tasksStarted = CountDownLatch(3)
        val interruptedCount = AtomicInteger(0)

        joroutineScope {
            val tasks = (1..3).map {
                launch {
                    tasksStarted.countDown()
                    try {
                        sleep(10_000)
                    } catch (e: InterruptedException) {
                        interruptedCount.incrementAndGet()
                    }
                }
            }

            assertTrue(tasksStarted.await(1, TimeUnit.SECONDS), "All tasks should have started")

            tasks.forEach { it.cancel() }
            sleep(200)

            assertEquals(3, interruptedCount.get(), "All tasks should have been interrupted")
        }
    }

    @Test
    fun `close only affects target task not siblings`() {
        val task1Started = CountDownLatch(1)
        val task2Started = CountDownLatch(1)
        val task1Interrupted = AtomicBoolean(false)
        val task2Completed = AtomicBoolean(false)

        joroutineScope {
            val task1 = launch {
                task1Started.countDown()
                try {
                    sleep(10_000)
                } catch (e: InterruptedException) {
                    task1Interrupted.set(true)
                }
            }

            launch {
                task2Started.countDown()
                sleep(50)
                task2Completed.set(true)
            }

            assertTrue(task1Started.await(1, TimeUnit.SECONDS))
            assertTrue(task2Started.await(1, TimeUnit.SECONDS))

            task1.cancel()
        }

        assertTrue(task1Interrupted.get(), "Task 1 should have been interrupted")
        assertTrue(task2Completed.get(), "Task 2 should have completed normally")
    }

    @Test
    fun `join after close returns normally`() {
        val taskStarted = CountDownLatch(1)

        joroutineScope {
            val task = launch {
                taskStarted.countDown()
                try {
                    sleep(10_000)
                } catch (e: InterruptedException) {
                    // Cancelled
                }
            }

            assertTrue(taskStarted.await(1, TimeUnit.SECONDS))
            task.cancel()
            task.join() // Should not throw, should return quickly
        }
    }
}
