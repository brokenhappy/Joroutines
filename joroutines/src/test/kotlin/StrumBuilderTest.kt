import com.woutwerkman.withControlAndSubjectExecutionAlignment
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.processNextEventInCurrentThread
import kotlinx.coroutines.withContext
import kotlin.test.Test
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.measureTime

class StrumBuilderTest {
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
}

suspend fun main() {
    (0..105)
        .map {
            measureTime {
                strum {
                    repeat(10_000) {
                        pass(it)
                    }
                }.forEach {}
            }.inWholeNanoseconds
        }
        .drop(5)
        .average()
        .nanoseconds
        .also(::println)
    (0..105)
        .map {
            measureTime {
                channelFlow {
                    repeat(10_000) {
                        send(it)
                    }
                }.collect {  }
            }.inWholeNanoseconds
        }
        .drop(5)
        .average()
        .nanoseconds
        .also(::println)
}

fun <T> strum(producer: StructuredStreamElementPasser<T>.() -> Unit): Strum<T> =
    strum(ThrowingConsumer { producer(it) })

fun <T> channelStrum(producer: StructuredStreamElementPasser<T>.() -> Unit): Strum<T> =
    channelStrum(ThrowingConsumer { producer(it) })