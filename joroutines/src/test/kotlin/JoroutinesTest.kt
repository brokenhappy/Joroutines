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
                align("async finish")
                7
            }
            align("async started")
            align("async finish")
            assertEquals(7, task.await())
        }
    }

    @Test
    fun `structured task join waits for child`() {
        var counter = 0
        joroutineScope {
            val task = launch {
                counter++
            }
            task.join()
            assertEquals(1, counter)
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
}
