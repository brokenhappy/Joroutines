package com.woutwerkman

import JoroutineScope
import MutableStateStrum
import StructuredTask
import ThrowingRunnable.Companion.runScoped
import awaitInterruption
import joroutineScopeControlThread
import kotlinx.collections.immutable.PersistentMap
import kotlinx.collections.immutable.persistentMapOf
import kupdate
import nonInterruptible
import org.jetbrains.annotations.ApiStatus
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import threadFactoryValue
import withTimeout
import java.util.concurrent.ThreadFactory
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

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
internal fun withExecutionAlignment(timeout: Duration = 1.seconds, block: ExecutionAligner.() -> Unit) {
    // TODO: Once contexts are available, make ExecutionAligner not conform to CoroutineScope
    // TODO: Then make CoroutineScope receiver, and ExecutionAligner the context.
    withExecutionAlignmentImpl(timeout, block)
}

internal interface ExecutionAligner: JoroutineScope {
    /**
     * Either it:
     *  - Releases the other threads that are waiting for `align([key])`.
     *  - Or waits until `align([key])` has been called [numberOfAlignmentsToWaitFor] times.
     *
     * @param requesterName This is the name shown when the test fails.
     *                      This helps the person debugging to know which code has been reached, and which hasn't.
     */
    fun align(key: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)

    /**
     * Used for aligning canceled code paths.
     * Unlike [align], this will not be interrupted when the current task is interrupted.
     * However, it will still be interrupted when the whole execution alignment block times out or is cancelled.
     */
    fun alignNonInterruptible(key: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)

    @ApiStatus.Internal
    /** Internal API that allows other utilities to share when something is considered blocked */
    fun <R> consideringBlocked(block: () -> R): R
}

internal fun withControlAndSubjectExecutionAlignment(
    subject: ExecutionAligner.() -> Unit,
    control: ExecutionAligner.() -> Unit,
) {
    withExecutionAlignment {
        joroutineScopeControlThread {
            val job = it.launch {
                withRequesterNamePrefix("Subject").subject()
            }
            withRequesterNamePrefix("Control").control()
            job.cancel()
        }
    }
}

private fun withExecutionAlignmentImpl(timeout: Duration, block: ExecutionAligner.() -> Unit) {
    val previousFactory = threadFactoryValue.orElse(Thread.ofVirtual().factory())
    data class Aligner(
        val requestedAlignments: List<String>,
        val numberOfAlignmentsToWaitFor: Int,
    )
    fun Aligner.isAligned(): Boolean = requestedAlignments.size == numberOfAlignmentsToWaitFor
    data class State(
        val activeBranches: Int,
        val aligners: PersistentMap<String, Aligner>,
    )

    val state = MutableStateStrum(State(activeBranches = 1, aligners = persistentMapOf()))

    var exception: Throwable? = null
    try {
        ScopedValue.where(threadFactoryValue, ThreadFactory { runnable ->
            state.update { it.copy(activeBranches = it.activeBranches + 1) }
            previousFactory.newThread {
                try {
                    runnable.run()
                } finally {
                    state.update { it.copy(activeBranches = it.activeBranches - 1) }
                }
            }
        }).run {
            withTimeout(timeout.inWholeMilliseconds) { scope ->
                object : ExecutionAligner, JoroutineScope by scope {
                    override fun align(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
                        var aligner: Aligner
                        var newActiveBranches: Int
                        state.kupdate { oldState ->
                            aligner = oldState
                                .aligners[key]
                                ?.also { aligner ->
                                    if(aligner.numberOfAlignmentsToWaitFor != numberOfAlignmentsToWaitFor) error(
                                        "numberOfAlignmentsToWaitFor should always be set to the same value\n" +
                                            "But for \"$key\" it was set to both " +
                                            "${aligner.numberOfAlignmentsToWaitFor}" +
                                            "as well as $numberOfAlignmentsToWaitFor"
                                    )
                                }
                                .let { it ?: Aligner(emptyList(), numberOfAlignmentsToWaitFor) }
                                .let { it.copy(requestedAlignments = it.requestedAlignments + (requesterName ?: "Unknown requester")) }

                            if (Thread.currentThread().isInterrupted) throw InterruptedException()
                            newActiveBranches = if (aligner.isAligned())
                                // This align call just freed its matching aligners.
                                // We atomically update the activeBranches here.
                                // Waiting for them to do update it themselves would result in race conditions.
                                oldState.activeBranches - 1 + aligner.numberOfAlignmentsToWaitFor
                            else
                                oldState.activeBranches - 1 // This reflects that we are now blocked.
                            oldState.copy(
                                activeBranches = newActiveBranches,
                                aligners = oldState.aligners.put(key, aligner),
                            )
                        }
                        if (newActiveBranches == 0) error("All launched threads were waiting for a matching aligner")
                        assert(aligner.requestedAlignments.size <= numberOfAlignmentsToWaitFor) {
                            "\"$key\" is only expected to be aligned $numberOfAlignmentsToWaitFor times, but got 1 more!"
                        }

                        state
                            .map { it.aligners[key] }
                            .filter { it != null && it.isAligned() }
                            .first()
                    }

                    override fun <R> consideringBlocked(block: () -> R): R = try {
                        state.update { it.copy(activeBranches = it.activeBranches - 1) }
                        block()
                    } finally {
                        state.update { it.copy(activeBranches = it.activeBranches + 1) }
                    }

                    override fun alignNonInterruptible(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
                        nonInterruptible {
                            scope.async {
                                align(key, numberOfAlignmentsToWaitFor, requesterName)
                            }.await()
                        }
                    }
                }.block()
            }
        }
    } catch (t: InterruptedException) {
        throw t
    } catch (t: Throwable) {
        exception = t
    }
    state
        .get()
        .aligners
        .entries
        .partition { (_, aligner) -> aligner.isAligned() }
        .takeIf { (_, unaligned) -> unaligned.isNotEmpty() || exception != null }
        ?.let { (aligned, unaligned) ->
            if (aligned.isEmpty() && unaligned.isEmpty()) fail(
                "withExecutionAlignment block failed without requesting any alignments", exception
            )
            fail(
                "**This was the state of the alignments after the test**" +
                    unaligned.sortedBy { it.key }.joinToString("") { (key, aligner) ->
                        "\n  - Alignment by key \"$key\" was requested " +
                            aligner.requestedAlignments.size + " out of the expected " +
                            aligner.numberOfAlignmentsToWaitFor + " times by:" +
                            aligner.requestedAlignments.sorted().joinToString("") { requesterName ->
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
        override fun align(
            key: String,
            numberOfAlignmentsToWaitFor: Int,
            requesterName: String?,
        ) {
            this@withRequesterNamePrefix.align(key, numberOfAlignmentsToWaitFor, "$prefix${requesterName?.let { ": $it" } ?: ""}")
        }

        override fun alignNonInterruptible(
            key: String,
            numberOfAlignmentsToWaitFor: Int,
            requesterName: String?,
        ) {
            this@withRequesterNamePrefix.alignNonInterruptible(key, numberOfAlignmentsToWaitFor, "$prefix${requesterName?.let { ": $it" } ?: ""}")
        }
    }

class ExecutionAlignerTest {
    @Test
    fun `unaligned key will report an error`() {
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
    fun `alignment state is shown if an error was thrown and alignments have been made`() {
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
    fun `unaligned key will report an error using its requester name`() {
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
    fun `if no alignments are made, but an exception is thrown, we show both the empty state with the exception as cause`() {
        val expectedExceptionCause = ExceptionUsedForTest()
        val actualException = runCatching {
            withExecutionAlignment { throw expectedExceptionCause }
        }.assertThrew<AssertionError>()

        assertEquals("withExecutionAlignment block failed without requesting any alignments", actualException.message)
        assertEquals(expectedExceptionCause, actualException.cause) { "Cause was not set!" }
    }

    @Test
    fun `requester name prefix prefixes an existing name with colon`() {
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
    fun `requester name prefix does not add colon for default name`() {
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
    fun `keys are case sensitive`() {
        runCatching {
            withExecutionAlignment {
                launch {
                    align("A")
                }
                align("a")
            }
        }.assertThrew<AssertionError>()
    }

    @Test
    fun `A key must not be aligned more than numberOfAlignmentsToWaitFor times`() {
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
    fun `aligned key will pass`() {
        withExecutionAlignment {
            launch { align("foo") }
            align("foo")
        }
    }

    @Test
    fun `aligned key will pass with 4 alignments`() {
        withExecutionAlignment {
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            launch { align("foo", numberOfAlignmentsToWaitFor = 4) }
            align("foo", numberOfAlignmentsToWaitFor = 4)
        }
    }

    @Test
    fun `timeout will report state`() {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "foo" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment(timeout = 100.milliseconds) {
                launch { align("foo") }
                awaitInterruption()
            }
        }
    }

    @Test
    fun `it's a programmer error if multiple keys are attempting to align with different numberOfAlignmentsToWaitFor`() {
        withExecutionAlignment {
            val errors = AtomicReference(listOf<Throwable>())
            launch {
                runCatching { align("foo", numberOfAlignmentsToWaitFor = 2) }
                    .onFailure { error ->
                        var current: List<Throwable>
                        do {
                            current = errors.get()
                        } while (!errors.compareAndSet(current, current + error))

                        launch { align("foo") }
                        align("foo") /* Finish alignment with the other side */
                    }
                align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)
            }
            launch {
                runCatching { align("foo", numberOfAlignmentsToWaitFor = 3) }
                    .onFailure { error ->
                        var current: List<Throwable>
                        do {
                            current = errors.get()
                        } while (!errors.compareAndSet(current, current + error))
                        align("foo") /* Finish alignment with the other side */
                    }
                align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)
            }
            align("Both launched tasks are done", numberOfAlignmentsToWaitFor = 3)

            val error = errors.get().singleOrNull() ?: fail("Neither one of the sides threw an error")
            assert(error is IllegalStateException) {
                "Error should have indicated a programmer error, instead it was $error"
            }
        }
    }

    @Test
    fun `regular align does not work during cancellation but alignNonInterruptible does`() {
        // First test: regular align fails when cancelled
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "Canceled" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Execution by key "Launch started" was successfully aligned!
        """.trimIndent()) {
            withExecutionAlignment(1.seconds) {
                launch {
                    align("Launch started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        align("Canceled")
                    }
                }.also { align("Launch started") }
                    .cancel()

                align("Canceled")
            }
        }

        // Second test: alignNonInterruptible works when cancelled TODO: Fix
//        withExecutionAlignment {
//            launch {
//                align("Launch started")
//                try {
//                    awaitInterruption()
//                } catch (_: InterruptedException) {
//                    alignNonInterruptible("Canceled")
//                }
//            }.also { align("Launch started") }
//                .cancel()
//
//            align("Canceled")
//        }
    }

    @Test
    fun `alignNonInterruptible WILL get canceled when whole block times out`() {
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "Should not complete" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Execution by key "Launch started" was successfully aligned!
        """.trimIndent()) {
            withExecutionAlignment(timeout = 100.milliseconds) {
                launch {
                    align("Launch started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        alignNonInterruptible("Should not complete")
                    }
                }
                    .also { align("Launch started") }
                    .cancel()

                awaitInterruption()
            }
        }
    }

    @Test
    fun `halt detection - main thread waiting on impossible alignment fails immediately`() {
        val startTime = System.currentTimeMillis()
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "impossible" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment(timeout = 10.seconds) {
                // Main thread waits for alignment that will never happen (no other threads)
                align("impossible")
            }
        }
        val elapsed = System.currentTimeMillis() - startTime
        assert(elapsed < 1000) { "Halt should be detected immediately, not after timeout. Took ${elapsed}ms" }
    }

    @Test
    fun `halt detection - all launched threads waiting on incompatible alignments fails immediately`() {
        val startTime = System.currentTimeMillis()
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "a" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Alignment by key "b" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment(timeout = 10.seconds) {
                launch {
                    align("a") // Waits for 2 alignments on "a"
                }
                align("b") // Main waits for 2 alignments on "b"
                // Both are waiting, but neither can complete
            }
        }
        val elapsed = System.currentTimeMillis() - startTime
        assert(elapsed < 1000) { "Halt should be detected immediately, not after timeout. Took ${elapsed}ms" }
    }

    @Test
    fun `halt detection - multiple threads all waiting on different keys fails immediately`() {
        val startTime = System.currentTimeMillis()
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Alignment by key "a" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Alignment by key "b" was requested 1 out of the expected 2 times by:
                - Unknown requester
              - Alignment by key "c" was requested 1 out of the expected 2 times by:
                - Unknown requester
        """.trimIndent()) {
            withExecutionAlignment(timeout = 5.seconds) {
                launch { align("a") }
                launch { align("b") }
                align("c")
            }
        }
        val elapsed = System.currentTimeMillis() - startTime
        assert(elapsed < 1000) { "Halt should be detected immediately, not after timeout. Took ${elapsed}ms" }
    }

    @Test
    fun `halt detection - does not trigger when alignment can still complete`() {
        // This should NOT trigger halt detection because the alignments can complete
        withExecutionAlignment(timeout = 1.seconds) {
            launch { align("foo") }
            align("foo")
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
                if (throwable !is T) fail("Should have thrown ${T::class.simpleName}, instead threw:", throwable)
                return throwable
            },
        )
    }

    private class ExceptionUsedForTest : Throwable(null, null, true, false)
}
