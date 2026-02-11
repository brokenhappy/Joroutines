package com.woutwerkman

import StructuredTask
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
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
 * See ExecutionAlignerTest for behavior details.
 */
internal fun withExecutionAlignment(timeout: Duration = 1.seconds, block: ExecutionAligner.() -> Unit) {
    withExecutionAlignmentImpl(timeout, block)
}

internal interface ExecutionAligner {
    /**
     * Either it:
     *  - Releases the other threads that are waiting for `align([key])`.
     *  - Or waits until `align([key])` has been called [numberOfAlignmentsToWaitFor] times.
     *
     * @param requesterName This is the name shown when the test fails.
     *                      This helps the person debugging to know which code has been reached, and which hasn't.
     */
    fun align(key: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)

    fun launch(block: ExecutionAligner.() -> Unit): StructuredTask
}

internal fun withControlAndSubjectExecutionAlignment(
    subject: ExecutionAligner.() -> Unit,
    control: ExecutionAligner.() -> Unit,
) {
    withExecutionAlignment {
        val job = launch {
            withRequesterNamePrefix("Subject").subject()
        }
        withRequesterNamePrefix("Control").control()
        job.cancel()
    }
}

private fun withExecutionAlignmentImpl(timeout: Duration, block: ExecutionAligner.() -> Unit) {
    class Aligner(
        val requestedAlignments: AtomicReference<List<String>>,
        val numberOfAlignmentsToWaitFor: Int,
        val countdown: java.util.concurrent.CountDownLatch,
    )
    fun Aligner.isAligned(): Boolean = requestedAlignments.get().size == numberOfAlignmentsToWaitFor
    fun Aligner.waitUntilAligned() {
        countdown.await()
    }

    val aligners = ConcurrentHashMap<String, Aligner>()
    var exception: Throwable? = null
    val runningThreads = ConcurrentHashMap.newKeySet<Thread>()
    val childExceptions = ConcurrentHashMap.newKeySet<Throwable>()
    val completionLatches = ConcurrentHashMap.newKeySet<java.util.concurrent.CountDownLatch>()

    val executionAligner = object : ExecutionAligner {
        val self = this
        override fun launch(block: ExecutionAligner.() -> Unit): StructuredTask {
            val completionLatch = java.util.concurrent.CountDownLatch(1)
            completionLatches.add(completionLatch)
            val thread = Thread.startVirtualThread {
                runningThreads.add(Thread.currentThread())
                try {
                    self.block()
                } catch (e: InterruptedException) {
                    // Expected on cancellation, don't record
                } catch (t: Throwable) {
                    childExceptions.add(t)
                } finally {
                    runningThreads.remove(Thread.currentThread())
                    completionLatch.countDown()
                }
            }
            return object : StructuredTask {
                override fun join() {
                    completionLatch.await()
                }

                override fun cancel() {
                    thread.interrupt()
                }
            }
        }

        override fun align(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
            val aligner = aligners.getOrPut(key) {
                Aligner(
                    AtomicReference(emptyList()),
                    numberOfAlignmentsToWaitFor,
                    java.util.concurrent.CountDownLatch(numberOfAlignmentsToWaitFor)
                )
            }
            if (aligner.numberOfAlignmentsToWaitFor != numberOfAlignmentsToWaitFor) {
                error(
                    "numberOfAlignmentsToWaitFor should always be set to the same value\n" +
                        "But for \"$key\" it was set to both " +
                        "${aligner.numberOfAlignmentsToWaitFor}" +
                        "as well as $numberOfAlignmentsToWaitFor"
                )
            }

            var nextValue: List<String>? = null
            while (nextValue == null) {
                if (Thread.currentThread().isInterrupted) throw InterruptedException()
                val current = aligner.requestedAlignments.get()
                val updated = current + (requesterName ?: "Unknown requester")
                if (aligner.requestedAlignments.compareAndSet(current, updated)) {
                    nextValue = updated
                }
            }

            if (nextValue.size > numberOfAlignmentsToWaitFor) {
                error("\"$key\" is only expected to be aligned $numberOfAlignmentsToWaitFor times, but got 1 more!")
            }

            aligner.countdown.countDown()
            aligner.waitUntilAligned()
        }
    }

    // Timeout watchdog
    val timeoutMillis = timeout.inWholeMilliseconds
    val timedOut = AtomicReference(false)
    val mainThread = Thread.currentThread()
    val watchdog = Thread.startVirtualThread {
        try {
            Thread.sleep(timeoutMillis)
            timedOut.set(true)
            // Interrupt all running threads including main
            mainThread.interrupt()
            runningThreads.forEach { it.interrupt() }
            // Release all waiting latches
            aligners.values.forEach { aligner ->
                while (aligner.countdown.count > 0) {
                    aligner.countdown.countDown()
                }
            }
        } catch (_: InterruptedException) {
            // Watchdog was cancelled because block completed in time
        }
    }

    try {
        executionAligner.block()
        // Wait for all child tasks to complete
        completionLatches.forEach { it.await() }
        // Check for child exceptions
        childExceptions.firstOrNull()?.let { throw it }
    } catch (t: Throwable) {
        if (t is InterruptedException && !timedOut.get()) throw t
        exception = t
    } finally {
        watchdog.interrupt()
        // Ensure all threads are interrupted on exit
        runningThreads.forEach { it.interrupt() }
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
                            aligner.requestedAlignments.get().size + " out of the expected " +
                            aligner.numberOfAlignmentsToWaitFor + " times by:" +
                            aligner.requestedAlignments.get().sorted().joinToString("") { requesterName ->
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
    object: ExecutionAligner {
        override fun launch(block: ExecutionAligner.() -> Unit): StructuredTask {
            return this@withRequesterNamePrefix.launch(block)
        }

        override fun align(
            key: String,
            numberOfAlignmentsToWaitFor: Int,
            requesterName: String?,
        ) {
            this@withRequesterNamePrefix.align(key, numberOfAlignmentsToWaitFor, "$prefix${requesterName?.let { ": $it" } ?: ""}")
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
                // Block forever - timeout will kick in
                Thread.sleep(Long.MAX_VALUE)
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
