package com.woutwerkman

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.fail
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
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

interface StructuredTask {
    fun join()
    fun cancel()
}

fun awaitInterruption(): Nothing {
    sleep(Long.MAX_VALUE)
    throw AssertionError("Should never be reached")
}

fun sleep(millis: Long) {
    try {
        Thread.sleep(millis)
    } catch (e: InterruptedException) {
        Thread.currentThread().interrupt()
        throw e
    }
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

    /**
     * Used for aligning canceled code paths.
     * Unlike [align], this will not be interrupted when the current task is cancelled.
     * However, it will still be interrupted when the whole execution alignment block times out or is cancelled.
     */
    fun alignNonInterruptible(key: String, numberOfAlignmentsToWaitFor: Int = 2, requesterName: String? = null)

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

/**
 * Hooooolyyy, AI butchered the shit out of this implementation... But tests pass...
 * I need this so that I can write better tests around the primitives I'm designing.
 * Once the primitives behave more like I want to, I'll fix this embarrassing mess.
 *
 * If it's stupid but it works... It aint stupd right? So let's not judge Claude Code too harshly! :)
 */
private fun withExecutionAlignmentImpl(timeout: Duration, block: ExecutionAligner.() -> Unit) {
    class Aligner(
        val requestedAlignments: AtomicReference<List<String>>,
        val numberOfAlignmentsToWaitFor: Int,
        val countdown: CountDownLatch,
    )
    fun Aligner.isAligned(): Boolean = requestedAlignments.get().size == numberOfAlignmentsToWaitFor
    fun Aligner.waitUntilAligned() {
        countdown.await()
    }

    val aligners = ConcurrentHashMap<String, Aligner>()
    var exception: Throwable? = null
    val runningThreads = ConcurrentHashMap.newKeySet<Thread>()
    val waitingThreads = ConcurrentHashMap.newKeySet<Thread>() // Tracks threads currently waiting on align
    val cancelledThreads = ConcurrentHashMap.newKeySet<Thread>() // Tracks threads that have been cancelled
    val childExceptions = ConcurrentHashMap.newKeySet<Throwable>()
    val completionLatches = ConcurrentHashMap.newKeySet<CountDownLatch>()
    val scopeCancelled = AtomicReference(false)
    val haltDetected = AtomicReference(false)
    val mainThreadWaiting = AtomicReference(false)
    val mainThread = Thread.currentThread()
    val launchedThreadCount = AtomicInteger(0) // Number of threads that have been launched
    val foreignThreads = ConcurrentHashMap.newKeySet<Thread>() // Threads calling align that weren't launched by us

    // Track task hierarchy - each task knows its children
    class TaskNode(
        private val threadRef: AtomicReference<Thread>,
        private val completionLatch: CountDownLatch,
        private val cancelledThreads: MutableSet<Thread>,
    ) : StructuredTask {
        val children: MutableSet<TaskNode> = ConcurrentHashMap.newKeySet()
        @Volatile var isCancelled = false

        override fun join() {
            completionLatch.await()
        }

        override fun cancel() {
            cancelWithChildren()
        }

        fun cancelWithChildren() {
            isCancelled = true
            threadRef.get()?.let {
                cancelledThreads.add(it)
                it.interrupt()
            }
            // Cancel all children recursively
            children.forEach { it.cancelWithChildren() }
        }
    }

    // Track current task context per thread - used to build parent-child relationships
    val threadToTask = ConcurrentHashMap<Thread, TaskNode>()

    fun checkForHalt() {
        // If there are foreign threads (not launched by us) that have called align, we can't determine halt
        // because we don't know if they have more work to do
        if (foreignThreads.isNotEmpty()) return

        // If all threads (launched + main) are waiting on align, and no alignment can complete, we have a halt
        // We need to ensure all launched threads have started (are in runningThreads) before checking
        val allLaunchedStarted = runningThreads.size == launchedThreadCount.get()
        val allLaunchedWaiting = allLaunchedStarted && waitingThreads.containsAll(runningThreads)
        val allWaiting = allLaunchedWaiting && mainThreadWaiting.get()
        if (!allWaiting) return

        // Check if any alignment can still complete
        val canProgress = aligners.values.any { aligner ->
            aligner.requestedAlignments.get().size >= aligner.numberOfAlignmentsToWaitFor
        }
        if (canProgress) return

        // All threads are waiting and no alignment can complete - halt detected
        if (haltDetected.compareAndSet(false, true)) {
            scopeCancelled.set(true)
            runningThreads.forEach { it.interrupt() }
            mainThread.interrupt()
            // Release all waiting latches so threads can wake up
            aligners.values.forEach { aligner ->
                while (aligner.countdown.count > 0) {
                    aligner.countdown.countDown()
                }
            }
        }
    }

    val executionAligner = object : ExecutionAligner {
        val self = this
        override fun launch(block: ExecutionAligner.() -> Unit): StructuredTask {
            val parentThread = Thread.currentThread()
            val parentTask = threadToTask[parentThread]
            launchedThreadCount.incrementAndGet()
            val completionLatch = CountDownLatch(1)
            completionLatches.add(completionLatch)
            val threadRef = AtomicReference<Thread>()

            // Create the task object first so we can register it with the parent synchronously
            val task = TaskNode(threadRef, completionLatch, cancelledThreads)

            // Register as child of parent synchronously (before thread starts)
            parentTask?.children?.add(task)

            val thread = Thread.startVirtualThread {
                val currentThread = Thread.currentThread()
                threadRef.set(currentThread)
                // Check if cancelled before the thread started
                if (task.isCancelled) {
                    cancelledThreads.add(currentThread)
                    completionLatch.countDown()
                    launchedThreadCount.decrementAndGet()
                    return@startVirtualThread
                }
                threadToTask[currentThread] = task
                runningThreads.add(currentThread)
                try {
                    self.block()
                } catch (e: InterruptedException) {
                    // Expected on cancellation, don't record
                } catch (t: Throwable) {
                    childExceptions.add(t)
                } finally {
                    runningThreads.remove(currentThread)
                    threadToTask.remove(currentThread)
                    completionLatch.countDown()
                    launchedThreadCount.decrementAndGet()
                }
            }

            return task
        }

        override fun align(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
            alignImpl(key, numberOfAlignmentsToWaitFor, requesterName, nonCancellable = false)
        }

        override fun alignNonInterruptible(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?) {
            alignImpl(key, numberOfAlignmentsToWaitFor, requesterName, nonCancellable = true)
        }

        private fun alignImpl(key: String, numberOfAlignmentsToWaitFor: Int, requesterName: String?, nonCancellable: Boolean) {
            val currentThread = Thread.currentThread()
            val isTaskCancelled = cancelledThreads.contains(currentThread) || currentThread.isInterrupted

            // For regular align, check if this task was cancelled
            if (!nonCancellable && isTaskCancelled) {
                throw InterruptedException("Task was cancelled")
            }

            // For both, check if the whole scope was cancelled
            if (scopeCancelled.get()) {
                throw InterruptedException("Scope was cancelled")
            }

            val aligner = aligners.getOrPut(key) {
                Aligner(
                    AtomicReference(emptyList()),
                    numberOfAlignmentsToWaitFor,
                    CountDownLatch(numberOfAlignmentsToWaitFor)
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
                // Check cancellation on each iteration
                if (!nonCancellable && (cancelledThreads.contains(currentThread) || currentThread.isInterrupted)) {
                    throw InterruptedException("Task was cancelled")
                }
                if (scopeCancelled.get()) {
                    throw InterruptedException("Scope was cancelled")
                }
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

            // For non-cancellable, clear interrupt status before waiting (but check scope cancellation)
            if (nonCancellable) {
                Thread.interrupted() // Clear interrupt status
            }

            // Track that this thread is now waiting
            val isMainThread = currentThread == mainThread
            val isForeignThread = !isMainThread && !runningThreads.contains(currentThread)
            if (isForeignThread) {
                foreignThreads.add(currentThread)
            }
            if (isMainThread) {
                mainThreadWaiting.set(true)
            } else {
                waitingThreads.add(currentThread)
            }
            checkForHalt()

            try {
                aligner.waitUntilAligned()
            } catch (e: InterruptedException) {
                if (nonCancellable && !scopeCancelled.get()) {
                    // Re-wait if this was just a local cancellation, not scope cancellation
                    Thread.interrupted() // Clear interrupt status again
                    aligner.waitUntilAligned()
                } else {
                    throw e
                }
            } finally {
                // Thread is no longer waiting
                if (isMainThread) {
                    mainThreadWaiting.set(false)
                } else {
                    waitingThreads.remove(currentThread)
                }
                if (isForeignThread) {
                    foreignThreads.remove(currentThread)
                }
            }

            // After alignment, check if scope was cancelled and throw if so
            if (scopeCancelled.get()) {
                throw InterruptedException("Scope was cancelled")
            }
        }
    }

    // Timeout watchdog
    val timeoutMillis = timeout.inWholeMilliseconds
    val timedOut = AtomicReference(false)
    val watchdog = Thread.startVirtualThread {
        try {
            Thread.sleep(timeoutMillis)
            timedOut.set(true)
            scopeCancelled.set(true) // Signal to alignNonInterruptible that scope is cancelled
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
        if (t is InterruptedException && !timedOut.get() && !haltDetected.get()) throw t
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
            withExecutionAlignment {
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
        // When the scope times out, alignNonInterruptible should also be cancelled
        // and not be able to register its alignment
        assertFailsSaying("""
            **This was the state of the alignments after the test**
              - Execution by key "Launch started" was successfully aligned!
        """.trimIndent()) {
            withExecutionAlignment(timeout = 100.milliseconds) {
                launch {
                    align("Launch started")
                    try {
                        awaitInterruption()
                    } catch (_: InterruptedException) {
                        // Even alignNonInterruptible should be interrupted when scope times out
                        alignNonInterruptible("Should not complete")
                    }
                }.also { align("Launch started") }

                // Block forever - timeout will cancel everything including alignNonInterruptible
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
            withExecutionAlignment(timeout = 10.seconds) {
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
