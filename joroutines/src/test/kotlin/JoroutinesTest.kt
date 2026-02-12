import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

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
                    align("Error: ${e.message}")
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
    fun `can launch from different thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    launch {
                        align("outer started")
                        launch {
                            align("inner started")
                        }
                    }
                }
            },
            control = {
                align("outer started")
                align("inner started")
            },
        )
    }

    @Test
    fun `can join from different thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = launch {
                        align("task started")
                        align("task done")
                    }
                    launch {
                        align("task started")
                        task.join()
                        align("join completed")
                    }
                }
            },
            control = {
                align("task done")
                align("join completed")
            },
        )
    }

    @Test
    fun `can cancel from different thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = launch {
                        align("task started")
                        try {
                            awaitInterruption()
                        } catch (e: InterruptedException) {
                            alignNonInterruptible("task cancelled")
                        }
                    }
                    launch {
                        align("task started")
                        task.cancel()
                        align("cancel called")
                    }
                }
            },
            control = {
                align("task cancelled")
                align("cancel called")
            },
        )
    }

    @Test
    fun `multiple launches from different threads run concurrently`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    launch {
                        align("task 1")
                    }
                    launch {
                        align("task 2")
                    }
                }
            },
            control = {
                align("task 1")
                align("task 2")
            },
        )
    }

    @Test
    fun `nested joroutineScope from different threads`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    launch {
                        align("outer started")
                        joroutineScope {
                            launch {
                                align("nested started")
                            }
                        }
                        align("outer done")
                    }
                }
            },
            control = {
                align("outer started")
                align("nested started")
                align("outer done")
            },
        )
    }

    @Test
    fun `launch and await from different threads`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = async {
                        align("async started")
                        42
                    }
                    launch {
                        align("async started")
                        val result = task.await()
                        align("result: $result")
                    }
                }
            },
            control = {
                align("result: 42")
            },
        )
    }

    @Test
    fun `cancel before task starts`() {
        joroutineScope {
            val task = launch {
                try {
                    awaitInterruption()
                } catch (e: InterruptedException) {
                    // Expected
                }
            }
            task.cancel()
            task.join()
        }
    }

    @Test
    fun `join multiple times from different threads`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = launch {
                        align("task running")
                    }
                    launch {
                        align("task running")
                        task.join()
                        align("first join")
                    }
                    launch {
                        task.join()
                        align("second join")
                    }
                }
            },
            control = {
                align("first join")
                align("second join")
            },
        )
    }

    @Test
    fun `join from parent thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = launch {
                        align("task started")
                    }
                    align("task started")
                    task.join()
                    align("joined")
                }
            },
            control = {
                align("joined")
            },
        )
    }

    @Test
    fun `cancel from parent thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val task = launch {
                        align("task started")
                        try {
                            awaitInterruption()
                        } catch (e: InterruptedException) {
                            alignNonInterruptible("task cancelled")
                        }
                    }
                    align("task started")
                    task.cancel()
                    align("cancelled")
                }
            },
            control = {
                align("task cancelled")
                align("cancelled")
            },
        )
    }

    @Test
    fun `async await from different thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val deferred = async {
                        align("computing")
                        42
                    }
                    launch {
                        align("computing")
                        align("result: ${deferred.await()}")
                    }
                }
            },
            control = {
                align("result: 42")
            },
        )
    }

    @Test
    fun `cancel async from different thread`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val deferred = async {
                        align("async started")
                        try {
                            awaitInterruption()
                            0
                        } catch (e: InterruptedException) {
                            alignNonInterruptible("async cancelled")
                            -1
                        }
                    }
                    launch {
                        align("async started")
                        deferred.cancel()
                        align("cancel called")
                    }
                }
            },
            control = {
                align("async cancelled")
                align("cancel called")
            },
        )
    }

    @Test
    fun `deeply nested launches from different threads`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    launch {
                        align("level 1")
                        launch {
                            align("level 2")
                            launch {
                                align("level 3")
                            }
                        }
                    }
                }
            },
            control = {
                align("level 1")
                align("level 2")
                align("level 3")
            },
        )
    }

    @Test
    fun `sibling tasks can join each other`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    val first = launch {
                        align("first started")
                        align("first done")
                    }
                    launch {
                        align("first started")
                        first.join()
                        align("second done after join")
                    }
                }
            },
            control = {
                align("first done")
                align("second done after join")
            },
        )
    }

    @Test
    fun `child task can outlive parent launch block`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                joroutineScope {
                    launch {
                        launch {
                            align("child started")
                            align("child done")
                        }
                        align("child started")
                        align("parent done")
                    }
                }
            },
            control = {
                align("parent done")
                align("child done")
            },
        )
    }
}
