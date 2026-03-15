import ThrowingFunction.Companion.applyScoped
import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import kotlin.test.*

class ResourceTest {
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
                align("Error: java.lang.IllegalStateException: boom")
            },
        )
    }

    @Test
    fun `resource returns value from use block`() {
        val result = resource {
            pass(10)
        }.use { value ->
            value * 2
        }
        assertEquals(20, result)
    }

    @Test
    fun `resource with null value`() {
        val result = resource<String?> {
            pass(null)
        }.use { value ->
            assertNull(value)
            "processed null"
        }
        assertEquals("processed null", result)
    }

    @Test
    fun `resource cancellation during production`() {
        withExecutionAlignment {
            val task = launch {
                resource<Nothing> {
                    align("Started producing resource")
                    try {
                        awaitInterruption()
                    } catch (t: InterruptedException) {
                        alignNonInterruptible("Producer interrupted")
                        throw t
                    }
                }.use {
                    fail("Should not reach here")
                }
            }
            align("Started producing resource")
            task.cancel()
            align("Producer interrupted")
        }
    }

    @Test
    fun `resource cancellation during consumption`() {
        withExecutionAlignment {
            val task = launch {
                resource {
                    pass("Woop")
                }.use {
                    align("Started consuming resource")
                    try {
                        awaitInterruption()
                    } catch (t: InterruptedException) {
                        alignNonInterruptible("Consumer interrupted")
                        throw t
                    }
                }
            }
            align("Started consuming resource")
            task.cancel()
            align("Consumer interrupted")
        }
    }

    @Test
    fun `nested resource usage`() {
        val result = resource { pass("outer") }.use { outer ->
            resource { pass("inner") }.use { inner ->
                "$outer-$inner"
            }
        }
        assertEquals("outer-inner", result)
    }

    @Test
    fun `multiple consumers of same resource fail gracefully`() {
        val res = resource {
            pass("value")
        }
        
        val firstResult = res.use { it }
        assertEquals("value", firstResult)
        
        // Second use should fail as resource is already consumed
        try {
            res.use { it }
            error("Should have thrown exception")
        } catch (e: IllegalStateException) {
            // Expected
        }
    }

    @Test
    fun `resource producer exception propagates to consumer`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                try {
                    resource<Nothing> {
                        align("Before throw")
                        error("producer error")
                    }.use {
                        align("Should not reach here")
                    }
                } catch (e: Throwable) {
                    align("Caught: ${e.message}")
                }
            },
            control = {
                align("Before throw")
                align("Caught: producer error")
            },
        )
    }
}

fun <T> resource(resourceProducer: ResourcePasser<T>.() -> Unit): Resource<T> =
    resource(ThrowingConsumer { resourceProducer(it) })

fun <T, R> Resource<T>.kuse(block: JoroutineScope.(T) -> R): R = this.use(applyScoped(block))