import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import org.jetbrains.lincheck.Lincheck
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class JoroutinesTest {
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
    fun `resource passes value and waits for consumer`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val res = resource {
                    try {
                        pass("value")
                    } finally {
                        align("Finished producing resource")
                    }
                }

                align("Before use")
                res.use {
                    align("Using $it")
                }
            },
            control = {
                align("Before use")
                align("Using value")
                align("Finished producing resource")
            },
        )
    }

    @Test
    fun `resource propagates consumer failure`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                try {
                    resource {
                        align("About to pass resource")
                        pass("value")
                    }.use {
                        error("boom")
                    }
                } catch (e: Throwable) {
                    align("Error: ${e.message}")
                }
            },
            control = {
                align("About to pass resource")
                align("Error: boom")
            },
        )
    }

    @Test
    fun `strum forEach delivers all items in order`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                strum {
                    align("About to pass: a")
                    pass("a")
                    align("About to pass: null")
                    pass(null)
                    align("About to pass: b")
                    pass("b")
                    align("Done")
                }.forEach {
                    align("Received $it")
                }
            },
            control = {
                align("About to pass: a")
                align("Received a")
                align("About to pass: null")
                align("Received null")
                align("About to pass: b")
                align("Received b")
                align("Done")
            },
        )
    }

    @Test
    fun `channel strum forEach delivers all items in order`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                channelStrum {
                    align("About to pass: 1")
                    pass(1)
                    align("About to pass: 2")
                    pass(2)
                    align("About to pass: 3")
                    pass(3)
                    align("Done")
                }.forEach {
                    align("Received $it")
                }
            },
            control = {
                align("About to pass: 1")
                align("Received 1")
                align("About to pass: 2")
                align("Received 2")
                align("About to pass: 3")
                align("Received 3")
                align("Done")
            },
        )
    }

    @Test
    fun `channel producer runs in parallel consumer`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                channelStrum {
                    pass(1)
                    align("Value 1", numberOfAlignmentsToWaitFor = 3)
                    pass(2)
                    align("Value 2", numberOfAlignmentsToWaitFor = 3)
                }.forEach {
                    align("Value $it", numberOfAlignmentsToWaitFor = 3)
                }
            },
            control = {
                align("Value 1", numberOfAlignmentsToWaitFor = 3)
                align("Value 2", numberOfAlignmentsToWaitFor = 3)
            },
        )
    }

    @Test
    fun `strum producer failure propagates to consumer`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                try {
                    strum {
                        align("About to pass: 1")
                        pass(1)
                        error("boom")
                    }.forEach {
                        align("Received $it")
                    }
                } catch (e: Exception) {
                    align("Error: ${e.cause!!.message}")
                }
            },
            control = {
                align("About to pass: 1")
                align("Received 1")
                align("Error: java.lang.IllegalStateException: boom")
            },
        )
    }

    @Test
    fun `can launch from different thread`(): Unit = Lincheck.runConcurrentTest {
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
    fun `can join from different thread`(): Unit = Lincheck.runConcurrentTest {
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
                    } catch (e: InterruptedException) {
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
    fun `nested joroutineScope from launched task`(): Unit = Lincheck.runConcurrentTest {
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
    fun `await from different thread`(): Unit = Lincheck.runConcurrentTest {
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
    fun `join waits for completion`(): Unit = Lincheck.runConcurrentTest {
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
    fun `join multiple times from different threads`(): Unit = Lincheck.runConcurrentTest {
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
    fun `cancel from parent thread`(): Unit = Lincheck.runConcurrentTest {
        withExecutionAlignment {
            val taskCancelled = AtomicBoolean(false)
            joroutineScope {
                val task = launch {
                    align("both started")
                    try {
                        awaitInterruption()
                    } catch (e: InterruptedException) {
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
    fun `cancel async from different thread`(): Unit = Lincheck.runConcurrentTest {
        withExecutionAlignment {
            val asyncCancelled = AtomicBoolean(false)
            joroutineScope {
                val deferred = async {
                    align("both started")
                    try {
                        awaitInterruption()
                        0
                    } catch (e: InterruptedException) {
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
    fun `deeply nested launches`(): Unit = Lincheck.runConcurrentTest {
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

    @Test
    fun `sibling tasks can join each other`(): Unit = Lincheck.runConcurrentTest {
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
    fun `scope waits for child to complete`(): Unit = Lincheck.runConcurrentTest {
        val childCompleted = AtomicBoolean(false)
        joroutineScope {
            launch {
                childCompleted.set(true)
            }
        }
        assertTrue(childCompleted.get())
    }
}
