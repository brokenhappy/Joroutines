import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import org.jetbrains.lincheck.Lincheck
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class StateStrumTest {
    @Test
    fun `MutableStateStrum provides initial value`() {
        val stateStrum = MutableStateStrum(42)
        assertEquals(42, stateStrum.value)
    }

    @Test
    fun `MutableStateStrum updates value`() {
        val stateStrum = MutableStateStrum(10)
        stateStrum.value = 20
        assertEquals(20, stateStrum.value)
    }

    @Test
    fun `MutableStateStrum collector receives initial value`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum(100)

                align("Before collecting")

                joroutineScope {
                    launch {
                        stateStrum.forEach { value ->
                            align("Received $value")
                            throw InterruptedException()
                        }
                    }
                }
            },
            control = {
                align("Before collecting")
                align("Received 100")
            },
        )
    }

    @Test
    fun `MutableStateStrum collector receives initial value and updates`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum(1)

                joroutineScope {
                    launch {
                        var count = 0
                        stateStrum.forEach { value ->
                            align("Received $value")
                            count++
                            if (count == 4) throw InterruptedException()
                        }
                    }

                    launch {
                        align("Received 1")
                        stateStrum.value = 2
                        align("Received 2")
                        stateStrum.value = 3
                        align("Received 3")
                        stateStrum.value = 4
                        align("Received 4")
                    }
                }
            },
            control = {
                align("Received 1")
                align("Received 2")
                align("Received 3")
                align("Received 4")
            },
        )
    }

    @Test
    fun `MutableStateStrum multiple collectors receive same updates`() = withExecutionAlignment {
        val stateStrum = MutableStateStrum(0)

        joroutineScope {
            launch {
                var count = 0
                stateStrum.forEach { value ->
                    align("Collector1: $value")
                    count++
                    if (count == 4) throw InterruptedException()
                }
            }

            launch {
                var count = 0
                stateStrum.forEach { value ->
                    align("Collector2: $value")
                    count++
                    if (count == 4) throw InterruptedException()
                }
            }

            launch {
                align("Collector1: 0", numberOfAlignmentsToWaitFor = 2)
                align("Collector2: 0", numberOfAlignmentsToWaitFor = 2)
                stateStrum.value = 1
                align("Collector1: 1", numberOfAlignmentsToWaitFor = 2)
                align("Collector2: 1", numberOfAlignmentsToWaitFor = 2)
                stateStrum.value = 2
                align("Collector1: 2", numberOfAlignmentsToWaitFor = 2)
                align("Collector2: 2", numberOfAlignmentsToWaitFor = 2)
                stateStrum.value = 3
                align("Collector1: 3", numberOfAlignmentsToWaitFor = 2)
                align("Collector2: 3", numberOfAlignmentsToWaitFor = 2)
            }
        }
    }

    @Test
    fun `MutableStateStrum does not emit if value unchanged with equals`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum(5)

                joroutineScope {
                    launch {
                        var count = 0
                        stateStrum.forEach { value ->
                            align("Received $value")
                            count++
                            if (count == 3) throw InterruptedException()
                        }
                    }

                    launch {
                        align("Received 5")
                        stateStrum.value = 5 // Same value - no emission
                        stateStrum.value = 10 // Different
                        align("Received 10")
                        stateStrum.value = 10 // Same value - no emission
                        stateStrum.value = 15 // Different
                        align("Received 15")
                    }
                }
            },
            control = {
                align("Received 5")
                align("Received 10")
                align("Received 15")
            },
        )
    }

    @Test
    fun `MutableStateStrum handles null values`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum<Int?>(null)

                joroutineScope {
                    launch {
                        var count = 0
                        stateStrum.forEach { value ->
                            align("Received $value")
                            count++
                            if (count == 4) throw InterruptedException()
                        }
                    }

                    launch {
                        align("Received null")
                        stateStrum.value = 1
                        align("Received 1")
                        stateStrum.value = null
                        align("Received null")
                        stateStrum.value = 3
                        align("Received 3")
                    }
                }
            },
            control = {
                align("Received null")
                align("Received 1")
                align("Received null")
                align("Received 3")
            },
        )
    }

    @Test
    fun `MutableStateStrum late collector receives current value`() = withExecutionAlignment {
        val stateStrum = MutableStateStrum(1)
        val collector1Count = AtomicInteger(0)
        val collector2Count = AtomicInteger(0)

        joroutineScope {
            launch {
                stateStrum.forEach {
                    align("Collector1: $it")
                    if (collector1Count.incrementAndGet() == 3) throw InterruptedException()
                }
            }

            launch {
                align("Collector1: 1")
                stateStrum.value = 2
                align("Collector1: 2")
                stateStrum.value = 3
                align("Collector1: 3")
            }

            launch {
                align("Collector1: 3")
                stateStrum.forEach {
                    align("Collector2: $it")
                    if (collector2Count.incrementAndGet() == 2) throw InterruptedException()
                }
            }

            launch {
                align("Collector2: 3")
                stateStrum.value = 4
                align("Collector2: 4")
            }
        }

        assertEquals(3, collector1Count.get())
        assertEquals(2, collector2Count.get())
    }

    @Test
    fun `MutableStateStrum collector can be cancelled`() = withExecutionAlignment {
        val stateStrum = MutableStateStrum(0)

        val task = launch {
            align("Collector started")
            try {
                stateStrum.forEach {
                    awaitInterruption()
                }
            } catch (e: InterruptedException) {
                alignNonInterruptible("task cancelled")
            }
        }

        launch {
            align("Collector started")
            task.cancel()
            align("task cancelled")
        }
    }

    @Test
    fun `MutableStateStrum is thread-safe with concurrent updates`(): Unit = Lincheck.runConcurrentTest {
        val stateStrum = MutableStateStrum(0)

        joroutineScope {
            launch {
                for (i in 1..5) {
                    stateStrum.value = i
                }
            }

            launch {
                for (i in 5..10) {
                    stateStrum.value = i
                }
            }
        }

        assertTrue(stateStrum.value in 1..10)
    }

    @Test
    fun `MutableStateStrum read and write are thread-safe`(): Unit = Lincheck.runConcurrentTest {
        withExecutionAlignment {
            val stateStrum = MutableStateStrum(0)
            val maxRead = AtomicInteger(0)

            joroutineScope {
                launch {
                    align("both started")
                    repeat(50) {
                        stateStrum.value = stateStrum.value + 1
                    }
                }

                launch {
                    align("both started")
                    repeat(50) {
                        val read = stateStrum.value
                        maxRead.updateAndGet { max(it, read) }
                    }
                }
            }

            assertTrue(maxRead.get() in 0..50)
        }
    }

    @Test
    fun `MutableStateStrum multiple rapid updates`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum(0)

                joroutineScope {
                    launch {
                        var count = 0
                        stateStrum.forEach { value ->
                            align("Received $value")
                            count++
                            if (count == 11) throw InterruptedException()
                        }
                    }

                    launch {
                        align("Received 0")
                        for (i in 1..10) {
                            stateStrum.value = i
                            align("Received $i")
                        }
                    }
                }
            },
            control = {
                align("Received 0")
                for (i in 1..10) {
                    align("Received $i")
                }
            },
        )
    }

    @Test
    fun `MutableStateStrum with data class detects changes`() {
        data class State(val counter: Int, val name: String)

        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = MutableStateStrum(State(0, "init"))

                joroutineScope {
                    launch {
                        var count = 0
                        stateStrum.forEach { value ->
                            align("Received $value")
                            count++
                            if (count == 3) throw InterruptedException()
                        }
                    }

                    launch {
                        align("Received State(counter=0, name=init)")
                        stateStrum.value = State(0, "init") // Same - no emit
                        stateStrum.value = State(1, "init") // Different
                        align("Received State(counter=1, name=init)")
                        stateStrum.value = State(1, "changed") // Different
                        align("Received State(counter=1, name=changed)")
                    }
                }
            },
            control = {
                align("Received State(counter=0, name=init)")
                align("Received State(counter=1, name=init)")
                align("Received State(counter=1, name=changed)")
            },
        )
    }

    @Test
    fun `MutableStateStrum concurrent collectors with different start times`(): Unit = Lincheck.runConcurrentTest {
        val stateStrum = MutableStateStrum(0)
        withControlAndSubjectExecutionAlignment(
            subject = {
                launch {
                    launch {
                        stateStrum.forEach { value ->
                            align("$value", numberOfAlignmentsToWaitFor = 3, requesterName = "collector 1")
                        }
                    }
                    launch {
                        stateStrum.forEach { value ->
                            align("$value", numberOfAlignmentsToWaitFor = 3, requesterName = "collector 2")
                        }
                    }
                }
            },
            control = {
                align("0", numberOfAlignmentsToWaitFor = 3)
                stateStrum.value = 1
                align("1", numberOfAlignmentsToWaitFor = 3)
                stateStrum.value = 2
                align("2", numberOfAlignmentsToWaitFor = 3)
            },
        )
    }
}

private fun max(a: Int, b: Int): Int = if (a > b) a else b
