import com.woutwerkman.withControlAndSubjectExecutionAlignment
import org.junit.jupiter.api.Assertions.assertFalse
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.Test
import kotlin.test.assertEquals

class StrumSharedTest {
    @Test
    fun `shared Eagerly with replay buffers values before collector`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                strum {
                    pass(1)
                    pass(2)
                    align("Emitted 2 values")
                }.shared(SharingStrategy.Eagerly, replay = 2).kuse { sharedStrum ->
                    sharedStrum.forEach { value ->
                        align("Received $value")
                    }
                }
            },
            control = {
                align("Emitted 2 values")
                align("Received 1")
                align("Received 2")
            },
        )
    }

    @Test
    fun `shared Eagerly with multiple collectors all receive values`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                channelStrum {
                    pass(1)
                    pass(2)
                    align("Done")
                }.shared(SharingStrategy.Eagerly, replay = 2).kuse { sharedStrum ->
                    launch {
                        sharedStrum.forEach {
                            align("$it", requesterName = "Collector1", numberOfAlignmentsToWaitFor = 3)
                        }
                    }

                    sharedStrum.forEach {
                        align("$it", requesterName = "Collector2", numberOfAlignmentsToWaitFor = 3)
                    }
                }
            },
            control = {
                align("1", numberOfAlignmentsToWaitFor = 3)
                align("2", numberOfAlignmentsToWaitFor = 3)
                align("Done")
            },
        )
    }

    @Test
    fun `shared Lazily waits for first collector before starting`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val started = AtomicReference(false)
                strum {
                    started.set(true)
                    align("Producer started")
                    pass(1)
                    align("Emitted 1")
                }.shared(SharingStrategy.Lazily, replay = 0).kuse { sharedStrum ->
                    align("Before collecting")
                    // Producer should NOT have started yet
                    assertEquals(false, started.get())

                    sharedStrum.forEach { value ->
                        align("Received $value")
                    }
                }
            },
            control = {
                align("Before collecting")
                align("Producer started")
                align("Received 1")
                align("Emitted 1")
            },
        )
    }

    @Test
    fun `shared Lazily with replay buffers values after first collector`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                strum {
                    pass(1)
                    pass(2)
                }.shared(SharingStrategy.Lazily, replay = 2).kuse { sharedStrum ->
                    launch {
                        sharedStrum.forEach { value ->
                            align("Collector1: $value")
                        }
                    }

                    sharedStrum.forEach { value ->
                        align("Collector2: $value")
                    }
                }
            },
            control = {
                align("Collector1: 1")
                align("Collector1: 2")
                align("Collector2: 1")
                align("Collector2: 2")
            },
        )
    }

    @Test
    fun `shared Lazily multiple collectors all receive same values`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                channelStrum {
                    align("Producer started")
                    pass(1)
                    pass(2)
                    align("Done")
                }.shared(SharingStrategy.Lazily, replay = 0).kuse { sharedStrum ->
                    launch {
                        sharedStrum.forEach {
                            align("Collector1: $it")
                        }
                    }

                    sharedStrum.forEach {
                        align("Collector2: $it")
                    }
                }
            },
            control = {
                align("Producer started")
                align("Collector1: 1")
                align("Collector2: 1")
                align("Collector1: 2")
                align("Collector2: 2")
                align("Done")
            },
        )
    }

    @Test
    fun `shared WhileSubscribed starts when first collector subscribes`() {
        withDeadlockDetection {
            withControlAndSubjectExecutionAlignment(
                subject = {
                    val started = AtomicReference(false)
                    strum {
                        started.set(true)
                        align("Producer started")
                        pass(1)
                        align("Emitted 1")
                    }.shared(SharingStrategy.WhileSubscribed(), replay = 0).kuse { sharedStrum ->
                        awaitDeadlock() // Make sure that all other threads are blocked
                        assertFalse(started.get()) { "Should not have started yet" }
                        align("Before collecting")
                        sharedStrum.forEach { value ->
                            align("Received $value")
                        }
                    }
                },
                control = {
                    align("Before collecting")
                    align("Producer started")
                    align("Received 1")
                    align("Emitted 1")
                },
            )
        }
    }

    @Test
    fun `shared WhileSubscribed with replay buffers values for new collectors`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                strum {
                    pass(1)
                    pass(2)
                    align("Done")
                }.shared(SharingStrategy.WhileSubscribed(), replay = 2).kuse { sharedStrum ->
                    // First collector receives fresh values
                    launch {
                        sharedStrum.forEach { value ->
                            align("Collector1: $value")
                        }
                    }

                    // Second collector gets replay
                    sharedStrum.forEach { value ->
                        align("Collector2: $value")
                    }
                }
            },
            control = {
                align("Collector1: 1")
                align("Collector1: 2")
                align("Done")
                align("Collector2: 1")
                align("Collector2: 2")
            },
        )
    }
}
