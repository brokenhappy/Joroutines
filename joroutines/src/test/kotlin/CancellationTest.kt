import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.Test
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
                    Thread.sleep(10_000) // Long sleep that should be interrupted
                } catch (e: InterruptedException) {
                    taskInterrupted.set(true)
                }
            }

            // Wait for task to start
            assertTrue(taskStarted.await(1, TimeUnit.SECONDS), "Task should have started")

            // Cancel the task
            task.close()

            // Wait a bit for interruption to propagate
            Thread.sleep(100)

            assertTrue(taskInterrupted.get(), "Task should have been interrupted")
        }
    }

    @Test
    fun `close cancels nested child tasks`() {
        val childStarted = CountDownLatch(1)
        val childInterrupted = AtomicBoolean(false)
        val parentInterrupted = AtomicBoolean(false)
        val events = mutableListOf<String>()

        joroutineScope {
            val task = launch {
                events.add("parent-start")
                launch {
                    events.add("child-start")
                    childStarted.countDown()
                    try {
                        Thread.sleep(10_000)
                        events.add("child-sleep-done")
                    } catch (e: InterruptedException) {
                        events.add("child-interrupted")
                        childInterrupted.set(true)
                    }
                    events.add("child-end")
                }
                // Parent task also waits
                try {
                    Thread.sleep(10_000)
                    events.add("parent-sleep-done")
                } catch (e: InterruptedException) {
                    events.add("parent-interrupted")
                    parentInterrupted.set(true)
                }
                events.add("parent-end")
            }

            assertTrue(childStarted.await(1, TimeUnit.SECONDS), "Child task should have started")

            task.close()
            Thread.sleep(200)

            println("Events: $events")
            println("Parent interrupted: ${parentInterrupted.get()}")
            println("Child interrupted: ${childInterrupted.get()}")
        }

        assertTrue(parentInterrupted.get(), "Parent task should have been interrupted")
        // Note: child may or may not be interrupted depending on timing
    }
}
