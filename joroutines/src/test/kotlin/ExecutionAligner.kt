package com.woutwerkman

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import java.util.concurrent.ConcurrentHashMap
import kotlin.time.Duration
import kotlin.time.Duration.Companion.minutes

/**
 * A utility to align concurrent execution. Used to prevent race conditions in tests regarding concurrent behavior.
 *
 * Inside the [block], calls to [ExecutionAligner.align] request alignment of execution.
 * If either:
 *   - [block] finishes, but not alignment requests have been aligned.
 *   - [block] throws an exception (including the [timeout] exception).
 * Then an assertion is raised that includes the state of all alignments (and the optional exception as a cause)
 *
 * See [ExecutionAlignerTest] for behavior details.
 */
internal suspend fun withExecutionAlignment(timeout: Duration = 1.minutes, block: suspend ExecutionAligner.() -> Unit) {
    // TODO: Once contexts are available, make ExecutionAligner not conform to CoroutineScope
    // TODO: Then make CoroutineScope receiver, and ExecutionAligner the context.
    withExecutionAlignmentImpl(timeout, block)
}

internal interface ExecutionAligner : CoroutineScope {
    /**
     * Either it:
     *  - Releases the other coroutines that are waiting for `align([key])`.
     *  - Or waits until `align([key])` has been called [numberOfAlignmentsToWaitFor] times.
     *
     * @param requesterName This is the name shown when the test fails.
     *                      This helps the person debugging to know which code has been reached, and which hasn't.
     */
    suspend fun align(key: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)
    /**
     * Used for aligning canceled code paths.
     * Is still canceled if the whole execution alignment block is canceled
     */
    suspend fun alignNonCancellable(name: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)
}

internal suspend fun withControlAndSubjectExecutionAlignment(
    subject: suspend ExecutionAligner.() -> Unit,
    control: suspend ExecutionAligner.() -> Unit,
) {
    withExecutionAlignment {
        coroutineScope {
            val job = launch {
                withRequesterNamePrefix("Subject").subject()
            }
            withRequesterNamePrefix("Control").control()
            job.cancel()
        }
    }
}

private suspend fun withExecutionAlignmentImpl(timeout: Duration, block: suspend ExecutionAligner.() -> Unit) {
    class Aligner(
        val requestedAlignments: MutableStateFlow<List<String>>,
        val numberOfAlignmentsToWaitFor: Int,
    )
    fun Aligner.isAligned(): Boolean = requestedAlignments.value.size == numberOfAlignmentsToWaitFor
    suspend fun Aligner.waitUntilAligned() {
        requestedAlignments.first { it.size == numberOfAlignmentsToWaitFor }
    }

    val aligners = ConcurrentHashMap<String, Aligner>()
    var exception: Throwable? = null
    try {
        withTimeout(timeout) {
            object : ExecutionAligner, CoroutineScope by this {
                override suspend fun align(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
                    val aligner = aligners.getOrPut(key) { Aligner(MutableStateFlow(emptyList()), numberOfAlignmentsToWaitFor) }
                    if(aligner.numberOfAlignmentsToWaitFor != numberOfAlignmentsToWaitFor) {
                        error(
                            "numberOfAlignmentsToWaitFor should always be set to the same value\n" +
                                "But for \"$key\" it was set to both " +
                                "${aligner.numberOfAlignmentsToWaitFor}" +
                                "as well as $numberOfAlignmentsToWaitFor"
                        )
                    }
                    coroutineScope {
                        val nextValue = aligner.requestedAlignments.updateAndGet {
                            ensureActive()
                            it + (requesterName ?: "Unknown requester")
                        }
                        assert(nextValue.size <= numberOfAlignmentsToWaitFor) {
                            "\"$key\" is only expected to be aligned $numberOfAlignmentsToWaitFor times, but got 1 more!"
                        }
                        aligner.waitUntilAligned()
                    }
                }

                override suspend fun alignNonCancellable(name: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
                    withContext(NonCancellable) {
                        this@withTimeout.launch {
                            align(name, numberOfAlignmentsToWaitFor, requesterName)
                        }.join()
                    }
                    this@withTimeout.ensureActive()
                }
            }.block()
        }
    } catch (t: Throwable) {
        if (t !is TimeoutCancellationException && t is CancellationException) throw t
        exception = t
    }
    aligners
        .entries
        .partition { (_, aligner) -> aligner.isAligned() }
        .takeIf { (_, unaligned) -> unaligned.isNotEmpty() || exception != null }
        ?.let { (aligned, unaligned) ->
            if (aligned.isEmpty() && unaligned.isEmpty()) {
                fail("withExecutionAlignment block failed without requesting any alignments", exception)
            }
            fail(
                "**This was the state of the alignments after the test**" +
                    unaligned.joinToString("") { (key, aligner) ->
                        "\n  - Alignment by key \"$key\" was requested " +
                            aligner.requestedAlignments.value.size + " out of the expected " +
                            aligner.numberOfAlignmentsToWaitFor + " times by:" +
                            aligner.requestedAlignments.value.sorted().joinToString("") { requesterName ->
                                "\n    - $requesterName"
                            }
                    } + aligned.joinToString("") { (key, _) ->
                    "\n  - Execution by key \"$key\" was successfully aligned!"
                },
                exception,
            )
        }
}

private fun ExecutionAligner.withRequesterNamePrefix(prefix: String): ExecutionAligner =
    object: ExecutionAligner by this {
        override suspend fun align(
            key: String,
            numberOfAlignmentsToWaitFor: Int,
            requesterName: String?,
        ) {
            this@withRequesterNamePrefix.align(key, numberOfAlignmentsToWaitFor, "$prefix${requesterName?.let { ": $it" } ?: ""}")
        }
    }

class ExecutionAlignerTest {
    @Test
    fun `unaligned key will report an error`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment {
                align("foo")
            }
        }
    }

    @Test
    fun `alignment state is shown if an error was thrown and alignments have been made`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Execution by key "foo" was successfully aligned!
        """.trimIndent()) {
            withExecutionAlignment {
                launch {
                    align("foo")
                    error("Crash!")
                }
                align("foo")
            }
        }
    }

    @Test
    fun `unaligned key will report an error using it's requester name`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Bar
        """.trimIndent()) {
            withExecutionAlignment {
                align("foo", requesterName = "Bar")
            }
        }
    }

    @Test
    fun `if no alignments are made, but an exception is thrown, we show both the empty state with the exception as cause`() = runTest {
        val expectedExceptionCause = ExceptionUsedForTest()
        val actualException = this@ExecutionAlignerTest.runCatching {
            withExecutionAlignment { throw expectedExceptionCause }
        }.assertThrew<AssertionError>()

        assertEquals("withExecutionAlignment block failed without requesting any alignments", actualException.message)
        assertEquals(expectedExceptionCause, actualException.cause) { "Cause was not set!" }
    }

    @Test
    fun `requester name prefix prefixes an existing name with colon`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "bar" was requested 1 out of the expected 2 times by:
                - Foo: Bar: Baz
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Foo: Bar
        """.trimIndent()) {
            withExecutionAlignment {
                launch {
                    withRequesterNamePrefix("Foo")
                        .withRequesterNamePrefix("Bar")
                        .align("bar", requesterName = "Baz")
                }
                withRequesterNamePrefix("Foo").align("foo", requesterName = "Bar")
            }
        }
    }

    @Test
    fun `requester name prefix prefixes does not add colon for default name`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Foo
        """.trimIndent()) {
            withExecutionAlignment {
                withRequesterNamePrefix("Foo").align("foo")
            }
        }
    }

    @Test
    fun `keys are case sensitive`() = runTest {
        runCatching {
            withExecutionAlignment {
                launch {
                    align("A")
                }
                align("a")
            }
        }.rethrowingCancellation().assertThrew<AssertionError>()
    }

    @Test
    fun `A key must not be aligned more than numberOfAlignmentsToWaitFor times`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 3 out of the expected 2 times by:
                - A
                - B
                - C
        """.trimIndent()) {
            withExecutionAlignment {
                launch { align("foo", requesterName = "A") }
                launch { align("foo", requesterName = "B") }
                align("foo", requesterName = "C")
            }
        }
    }

    @Test
    fun `regular align does not work during cancellation but alignNonCancellable does`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "Canceled" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Execution by key "Launch started" was successfully aligned!
        """.trimIndent()) {
            withExecutionAlignment {
                launch {
                    align("Launch started")
                    try {
                        awaitCancellation()
                    } finally {
                        align("Canceled")
                    }
                }.also { align("Launch started") }
                    .cancel()

                align("Canceled")
            }
        }

        withExecutionAlignment {
            launch {
                align("Launch started")
                try {
                    awaitCancellation()
                } finally {
                    alignNonCancellable("Canceled")
                }
            }.also { align("Launch started") }
                .cancel()

            align("Canceled")
        }
    }

    @Test
    fun `alignNonCancellable WILL get canceled when whole block gets cancelled`() = runTest {
        val expectedReason = "Woah!!!!!#@#$"
        withExecutionAlignment {
            val outerAligner = this
            launch {
                withExecutionAlignment {
                    outerAligner.align("Inner aligner ready to be canceled")
                    try {
                        awaitCancellation()
                    } finally {
                        val actualCancellationException = runCatching { alignNonCancellable("Canceled") }
                            .assertThrew<CancellationException>()
                        if (expectedReason != actualCancellationException.message) {
                            fail("Incorrect reason to cancel!", actualCancellationException)
                        }
                    }
                }
            }.also { align("Inner aligner ready to be canceled") }
                .cancel(CancellationException(expectedReason))
        }
    }

    @Test
    fun `aligned key will pass`() = runTest {
        withExecutionAlignment {
            launch { align("foo") }
            align("foo")
        }
    }

    @Test
    fun `aligned key will pass with 4 alignments`() = runTest {
        withExecutionAlignment {
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            align("foo", numberOfAlignmentsToWaitFor = 4)
        }
    }

    @Test
    fun `timeout will report state`() = runTest {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment {
                launch { align("foo") }
                awaitCancellation()
            }
        }
    }

    @Test
    fun `it's a programmer error if multiple keys are attempting to align with different numberOfAlignmentsToWaitFor`() = runTest {
        withExecutionAlignment {
            val errors = MutableStateFlow(listOf<Throwable>())
            launch {
                runCatching { align("foo", numberOfAlignmentsToWaitFor = 2) }
                    .rethrowingCancellation()
                    .onFailure { error ->
                        errors.update { it + error }
                        launch { align("foo") }
                        align("foo") /* Finish alignment with the other side */
                    }
                align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)
            }
            launch {
                runCatching { align("foo", numberOfAlignmentsToWaitFor = 3) }
                    .rethrowingCancellation()
                    .onFailure { error ->
                        errors.update { it + error }
                        align("foo") /* Finish alignment with the other side */
                    }
                align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)
            }
            align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)

            val error = errors.value.singleOrNull() ?: fail("Neither one of the sides threw an error")
            assert(error is IllegalStateException) {
                "Error should have indicated a programmer error, instead it was $error"
            }
        }
    }

    private inline fun assertFailsSaying(assertionFailureText: String, failingTest: () -> Any?) {
        runCatching { failingTest() }.assertIsAssertionErrorSaying(assertionFailureText)
    }

    private fun Result<Any?>.assertIsAssertionErrorSaying(assertionFailureText: String) {
        assertEquals(assertionFailureText, this.assertThrew<AssertionError>().message, "Test failed with wrong message")
    }

    private inline fun <reified T> Result<Any?>.assertThrew(): T {
        fold(
            onSuccess = { fail("Test should throw ${T::class.simpleName}, but instead it succeeded returning: $it") },
            onFailure = { throwable ->
                if (throwable !is T) fail("Should have thrown Assertion errors, instead threw:", throwable)
                return throwable
            },
        )
    }

    private class ExceptionUsedForTest : Throwable(null, null, true, false)

    private fun <T: Result<Any?>> T.rethrowingCancellation(): T =
        this.also { onFailure { if (it is CancellationException) throw it } }
}
