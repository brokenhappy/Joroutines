import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import org.opentest4j.AssertionFailedError
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class JoroutineScopeTest {
    @Test
    fun `async returns value`() {
        val result = joroutineScope {
            async { 42 }.await()
        }
        assertEquals(42, result)
    }

    @Test
    fun `async runs concurrently with parent`() = withExecutionAlignment {
        joroutineScope {
            val task = async {
                align("async started")
                7
            }
            align("async started")
            assertEquals(7, task.await())
        }
    }

    @Test
    fun `can launch from different thread`() {
        val innerRan = AtomicBoolean(false)
        joroutineScope {
            launch {
                launch {
                    innerRan.set(true)
                }
            }
        }
        assertTrue(innerRan.get())
    }

    @Test
    fun `can join from different thread`() {
        withExecutionAlignment {
            val taskCompleted = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    align("both started")
                    taskCompleted.set(true)
                }
                launch {
                    align("both started")
                    task.join()
                    assertTrue(taskCompleted.get()) // join must wait for task to complete
                }
            }
        }
    }

    @Test
    fun `can cancel from different thread`() {
        withExecutionAlignment {
            joroutineScope {
                val task = launch {
                    align("both started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        alignNonInterruptible("task cancelled")
                    }
                }
                launch {
                    align("both started")
                    task.cancel()
                    align("task cancelled")
                }
            }
        }
    }

    @Test
    fun `multiple launches from different threads run concurrently`() {
        withExecutionAlignment {
            joroutineScope {
                launch {
                    align("running")
                }
                launch {
                    align("running")
                }
            }
        }
    }

    @Test
    fun `nested joroutineScope from launched task`() {
        val nestedRan = AtomicBoolean(false)
        joroutineScope {
            launch {
                joroutineScope {
                    launch {
                        nestedRan.set(true)
                    }
                }
            }
        }
        assertTrue(nestedRan.get())
    }

    @Test
    fun `await from different thread`() {
        withExecutionAlignment {
            val result = AtomicInteger(0)
            joroutineScope {
                val task = async {
                    align("both started")
                    42
                }
                launch {
                    align("both started")
                    result.set(task.await())
                }
            }
            assertEquals(42, result.get())
        }
    }

    @Test
    fun `join waits for completion`() {
        withExecutionAlignment {
            val taskCompleted = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    align("both started")
                    taskCompleted.set(true)
                }
                align("both started")
                task.join()
                assertTrue(taskCompleted.get()) // join must wait
            }
        }
    }

    @Test
    fun `join multiple times from different threads`() {
        withExecutionAlignment {
            val taskCompleted = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    align("all started", numberOfAlignmentsToWaitFor = 3)
                    taskCompleted.set(true)
                }
                launch {
                    align("all started", numberOfAlignmentsToWaitFor = 3)
                    task.join()
                    assertTrue(taskCompleted.get())
                }
                launch {
                    align("all started", numberOfAlignmentsToWaitFor = 3)
                    task.join()
                    assertTrue(taskCompleted.get())
                }
            }
        }
    }

    @Test
    fun `cancel from parent thread`() {
        withExecutionAlignment {
            val taskCancelled = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    align("both started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        taskCancelled.set(true)
                    }
                }
                align("both started")
                task.cancel()
            }
            assertTrue(taskCancelled.get())
        }
    }

    @Test
    fun `cancel async from different thread`() {
        withExecutionAlignment {
            val asyncCancelled = AtomicBoolean(false)
            joroutineScope {
                val deferred = async {
                    align("both started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        asyncCancelled.set(true)
                        -1
                    }
                }
                launch {
                    align("both started")
                    deferred.cancel()
                }
            }
            assertTrue(asyncCancelled.get())
        }
    }

    @Test
    fun `deeply nested launches`() {
        val level3Ran = AtomicBoolean(false)
        joroutineScope {
            launch {
                launch {
                    launch {
                        level3Ran.set(true)
                    }
                }
            }
        }
        assertTrue(level3Ran.get())
    }

    /** This is the critical atomicity guarantee of a launch */
    @Test
    fun `launch after cancellation is still run`() {
        val future = CompletableFuture<Unit>()
        // We create an extra scope to make sure we don't interrupt the testing scope
        joroutineScope {
            launch {
                val thread = Thread.currentThread()
                joroutineScope { scope ->
                    thread.interrupt()
                    scope.launch {
                        future.complete(Unit)
                    }
                }
            }
        }
        future.get(100, TimeUnit.MILLISECONDS)
    }

    @Test
    fun `sibling tasks can join each other`() {
        withExecutionAlignment {
            val joinFinished = AtomicBoolean(false)
            joroutineScope {
                val first = launch {
                    align("Both launched")
                    assertFalse(joinFinished.get())
                }
                launch {
                    align("Both launched")
                    first.join()
                    joinFinished.set(true)
                }
            }
        }
    }

    @Test
    fun `scope waits for child to complete`() {
        val childCompleted = AtomicBoolean(false)
        joroutineScope {
            launch {
                childCompleted.set(true)
            }
        }
        assertTrue(childCompleted.get())
    }

    // Exception handling tests

    @Test
    fun `exception in launched task propagates to scope`() {
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    error("task failed")
                }
            }
        }
        assertEquals("task failed", exception.message)
    }

    @Test
    fun `exception in async task propagates on await`() {
        println("Starting test")
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                val deferred = async {
                    error("async failed")
                }
                deferred.await()
            }
        }
        assertEquals("async failed", exception.message)
    }

    @Test
    fun `exception in nested launch propagates to parent scope`() {
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    launch {
                        error("nested task failed")
                    }
                }
            }
        }
        assertEquals("nested task failed", exception.message)
    }

    @Test
    fun `exception in one sibling cancels other siblings`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                try {
                    joroutineScope {
                        launch {
                            align("both started", numberOfAlignmentsToWaitFor = 3)
                            error("first task failed")
                        }
                        launch {
                            align("both started", numberOfAlignmentsToWaitFor = 3)
                            try {
                                awaitInterruption()
                            } catch (_: InterruptedException) {
                                alignNonInterruptible("sibling cancelled")
                            }
                        }
                    }
                } catch (_: IllegalStateException) {
                    // Expected
                }
            },
            control = {
                align("both started", numberOfAlignmentsToWaitFor = 3)
                alignNonInterruptible("sibling cancelled")
            },
        )
    }

    @Test
    fun `exception after successful tasks still propagates`() {
        val exception = assertFailsWith<AssertionFailedError> {
            withExecutionAlignment {
                joroutineScope {
                    launch {
                        align("first task started")
                    }
                    launch {
                        align("first task started")
                        error("second task failed")
                    }
                }
            }
        }.cause!!
        assertEquals("second task failed", exception.message)
    }

    @Test
    fun `multiple exceptions result in a single exception with suppressed`() {
        withExecutionAlignment {
            val exception = assertFailsWith<IllegalStateException> {
                joroutineScope {
                    launch {
                        align("both started")
                        error("first error")
                    }
                    launch {
                        align("both started")
                        error("second error")
                    }
                }
            }

            // First exception should be thrown, second may be suppressed
            assertTrue(
                setOf(
                    exception.message,
                    exception.suppressed.firstOrNull()?.message,
                ) in listOf(
                    setOf("first error", null),
                    setOf("second error", null),
                    setOf("first error", "second error"),
                ),
            )
        }
    }

    @Test
    fun `exception in parent scope cancels child tasks`() {
        withExecutionAlignment {
            val childCancelled = AtomicBoolean(false)
            try {
                joroutineScope {
                    launch {
                        try {
                            align("child started")
                            awaitInterruption()
                        } catch (_: InterruptedException) {
                            childCancelled.set(true)
                        }
                    }
                    align("child started")
                    error("parent error")
                }
            } catch (_: IllegalStateException) {
                // Expected
            }
            assertTrue(childCancelled.get())
        }
    }

    @Test
    fun `exception preserves stack trace`() {

        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    fun throwFromNestedFunction(): Nothing {
                        error("nested error")
                    }
                    throwFromNestedFunction()
                }
            }
        }
        assertEquals("nested error", exception.message)
        assertTrue(exception.stackTrace.any { "throwFromNestedFunction" in it.methodName })
    }


    @Test
    fun `checked exception in task propagates wrapped`() {
        val exception = assertFailsWith<Exception> {
            joroutineScope {
                launch {
                    throw java.io.IOException("io error")
                }
            }
        }
        assertIs<java.io.IOException>(exception)
        assertEquals("io error", exception.message)
    }

    @Test
    fun `exception in deeply nested scope propagates to root`() {
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    launch {
                        launch {
                            error("deep error")
                        }
                    }
                }
            }
        }
        assertEquals("deep error", exception.message)
    }

    @Test
    fun `finally block runs on exception`() {
        val finallyRan = AtomicBoolean(false)
        try {
            joroutineScope {
                launch {
                    try {
                        error("task error")
                    } finally {
                        finallyRan.set(true)
                    }
                }
            }
        } catch (_: IllegalStateException) {
            // Expected
        }
        assertTrue(finallyRan.get())
    }

    @Test
    fun `finally block runs on cancellation`() {
        withExecutionAlignment {
            val finallyRan = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    try {
                        align("task started")
                        awaitInterruption()
                    } finally {
                        finallyRan.set(true)
                    }
                }
                align("task started")
                task.cancel()
            }
            assertTrue(finallyRan.get())
        }
    }

    @Test
    fun `exception in finally block propagates`() {
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    try {
                        // Normal completion
                    } finally {
                        error("finally error")
                    }
                }
            }
        }
        assertEquals("finally error", exception.message)
    }

    @Test
    fun `runtime exception propagates unwrapped`() {
        val exception = assertFailsWith<NullPointerException> {
            joroutineScope {
                launch {
                    throw NullPointerException("null error")
                }
            }
        }
        assertEquals("null error", exception.message)
    }

    @Test
    fun `exception from different thread propagates correctly`() {
        val exception = assertFailsWith<IllegalStateException> {
            joroutineScope {
                launch {
                    launch {
                        error("threaded error")
                    }
                }
            }
        }
        assertEquals("threaded error", exception.message)
    }
}

fun <T> joroutineScope(block: JoroutineScope.() -> T): T = joroutineScope(ThrowingFunction { block(it) })