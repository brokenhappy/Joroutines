import com.woutwerkman.awaitInterruption
import com.woutwerkman.joroutines.StateStrumImpl
import com.woutwerkman.withControlAndSubjectExecutionAlignment
import com.woutwerkman.withExecutionAlignment
import org.jetbrains.lincheck.Lincheck
import java.util.concurrent.CompletableFuture
import kotlin.test.Test
import kotlin.test.assertEquals

class StateStrumTest {
    @Test
    fun `StateStrumImpl provides initial value`() {
        val stateStrum = StateStrumImpl(42)
        assertEquals(42, stateStrum.value)
    }

    @Test
    fun `StateStrumImpl update is atomic`(): Unit = Lincheck.runConcurrentTest {
        val stateStrum = StateStrumImpl(10)
        stateStrum.value = 20
        assertEquals(20, stateStrum.value)
    }

    @Test
    fun `StateStrumImpl collector receives initial value`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = StateStrumImpl(100)

                align("Before collecting")

                launch {
                    stateStrum.forEach { value ->
                        align("Received $value")
                        throw InterruptedException()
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
    fun `StateStrumImpl collector receives initial value and updates`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = StateStrumImpl(1)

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
    fun `StateStrumImpl multiple collectors receive same updates`() = withExecutionAlignment {
        val stateStrum = StateStrumImpl(0)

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

    @Test
    fun `StateStrumImpl does not emit if value unchanged with equals`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = StateStrumImpl(5)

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
            },
            control = {
                align("Received 5")
                align("Received 10")
                align("Received 15")
            },
        )
    }

    @Test
    fun `StateStrumImpl handles null values`() {
        val stateStrum = StateStrumImpl<Int?>(null)
        withControlAndSubjectExecutionAlignment(
            subject = {
                var count = 0
                stateStrum.forEach { value ->
                    count++
                    align("Received $value $count")
                    if (count == 4) throw InterruptedException()
                }
            },
            control = {
                align("Received null 1")
                stateStrum.value = 1
                align("Received 1 2")
                stateStrum.value = null
                align("Received null 3")
                stateStrum.value = 3
                align("Received 3 4")
            },
        )
    }

    @Test
    fun `StateStrumImpl late collector receives current value`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = StateStrumImpl(1)

                launch {
                    stateStrum.forEach {
                        align(
                            "Got: $it",
                            numberOfAlignmentsToWaitFor = if (it == 3) 3 else 2,
                        )
                    }
                }

                launch {
                    align("Got: 1")
                    stateStrum.value = 2
                    align("Got: 2")
                    stateStrum.value = 3
                    align("Got: 3", numberOfAlignmentsToWaitFor = 3)
                }

                launch {
                    align("Got: 3", numberOfAlignmentsToWaitFor = 3)
                    stateStrum.forEach {
                        assertEquals(3, it)
                        align("Assertion done!")
                        throw InterruptedException()
                    }
                }
            },
            control = {
                align("Assertion done!")
            }
        )
    }

    @Test
    fun `StateStrumImpl collector can be cancelled`(): Unit = Lincheck.runConcurrentTest {
        withExecutionAlignment {
            val stateStrum = StateStrumImpl(0)

            val task = launch {
                align("Collector started", requesterName = "Subject")
                try {
                    stateStrum.forEach {
                        awaitInterruption()
                    }
                } catch (e: InterruptedException) {
                    alignNonInterruptible("task cancelled", requesterName = "Subject")
                }
            }

            launch {
                align("Collector started", requesterName = "Control")
                task.cancel()
                align("task cancelled", requesterName = "Control")
            }
        }
    }

//    @Test
//    fun `StateStrumImpl is thread-safe with concurrent updates`(): Unit = Lincheck.runConcurrentTest {
//        val stateStrum = StateStrumImpl(0)
//
//        val a = Thread.ofVirtual().start {
//            for (i in 1..5) {
//                stateStrum.value = i
//            }
//        }
//
//        val b = Thread.ofVirtual().start {
//            for (i in 5..10) {
//                stateStrum.value = i
//            }
//        }
//        a.join()
//        b.join()
//
//        assertTrue(stateStrum.value in 1..10)
//    }

//    private class ControlFlowExceptionForTestBelowBecauseLocalExceptionsAreNotSupportedYet: RuntimeException()
//
//    @Test
//    fun `StateStrumImpl read and write are thread-safe`(): Unit {
//        val allStates = Collections.newSetFromMap<List<Int>>(ConcurrentHashMap())
//        Lincheck.runConcurrentTest {
//            val stateStrum = StateStrumImpl(0)
//            val a = CompletableFuture<Unit>()
//            val b = CompletableFuture<List<Int>>()
//            Thread {
//                a.run {
//                    stateStrum.value = 1
//                    stateStrum.value = 2
//                }
//            }.start()
//            Thread {
//                b.run {
//                    buildList {
//                        try {
//                            stateStrum.forEach {
//                                add(it)
//                                if (it == 2) throw ControlFlowExceptionForTestBelowBecauseLocalExceptionsAreNotSupportedYet()
//                            }
//                        } catch (_: ControlFlowExceptionForTestBelowBecauseLocalExceptionsAreNotSupportedYet) {
//                        }
//                    }
//                }
//            }.start()
//
//            a.get()
//            allStates.add(b.get().also(::println))
//        }
//        assertEquals(
//            setOf(listOf(0, 1, 2), listOf(0, 2), listOf(1, 2), listOf(2)),
//            allStates,
//        )
//    }

    @Test
    fun `StateStrumImpl with data class detects changes`() {
        data class State(val counter: Int, val name: String)

        withControlAndSubjectExecutionAlignment(
            subject = {
                val stateStrum = StateStrumImpl(State(0, "init"))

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
            },
            control = {
                align("Received State(counter=0, name=init)")
                align("Received State(counter=1, name=init)")
                align("Received State(counter=1, name=changed)")
            },
        )
    }

    @Test
    fun `StateStrumImpl concurrent collectors with different start times`() {
        val stateStrum = StateStrumImpl(0)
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

private fun <T> CompletableFuture<T>.run(action: () -> T) {
    try {
        complete(action())
    } catch (e: Throwable) {
        completeExceptionally(e)
    }
}
