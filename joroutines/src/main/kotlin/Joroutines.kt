import java.time.Duration
import java.util.*
import java.util.concurrent.*
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport

/**
 * Represents a STRUctured STReaM. A Stream, but it's compatible with structured concurrency.
 */
interface Strum<out T> {
    fun forEach(consumer: ThrowingConsumer<in T>)

    /**
     * Runs [consumer] for each element in the stream similar to [forEach].
     */
    fun forEachLatest(consumer: ThrowingConsumer<in T>) {
        joroutineScope { scope ->
            var job: StructuredTask? = null
            forEach { element ->
                job?.cancel()
                job?.join()
                job = scope.launch {
                    consumer.acceptThrowing(element)
                }
            }
        }
    }
}

interface StructuredStreamElementPasser<T>: JoroutineScope {
interface StructuredStreamElementPasser<T> {
    fun pass(element: T)
}

fun <T> strum(producer: ThrowingConsumer<StructuredStreamElementPasser<T>>): Strum<T> = RendezvousStructuredStream(producer)
fun <T> channelStrum(producer: ThrowingConsumer<StructuredStreamElementPasser<T>>): Strum<T> =
    QueueBackedStructuredStream(producer, 64)

interface Resource<out T> {
    fun <R> use(consumer: ThrowingFunction<in T, R>): R
}

interface ResourcePasser<T>: JoroutineScope {
    /** Passes the resource produced by a producer to a resource consumer */
    fun pass(resource: T): ProofYouCalledPass
}

interface JoroutineScope {
    fun launch(block: ThrowingConsumer<in JoroutineScope>): StructuredTask
    fun <T> async(block: ThrowingFunction<in JoroutineScope, T>): DeferredTask<T>
}

interface StructuredTask {
    fun join()
    fun cancel()
}
interface DeferredTask<T>: StructuredTask {
    fun await(): T
}

fun <T> withTimeout(timeoutMillis: Long, block: ThrowingFunction<in JoroutineScope, T>): T = joroutineScopeInternal(
    StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow()) { config ->
        config.withTimeout(Duration.ofMillis(timeoutMillis))
    },
    block,
)

fun awaitInterruption(): Nothing {
    sleep(Long.MAX_VALUE)
    throw AssertionError("Should never be reached")
}

fun <T> joroutineScope(block: ThrowingFunction<in JoroutineScope, T>): T =
    joroutineScopeInternal(StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow()), block)

fun <T> joroutineScopeInternal(
    scope: StructuredTaskScope<Any?, Any>,
    block: ThrowingFunction<in JoroutineScope, T>,
): T = scope.use { forkScope ->
    val forkMessages = ArrayBlockingQueue<Any>(8)
    val runningForkCounter = AtomicInteger(1) // Start at 1 to account for main branch

    fun decrementForkCounter() {
        val newNum = runningForkCounter.decrementAndGet()
        if (newNum == 0) forkMessages.put(StopSignal)
    }

    val mainBranch = forkScope.fork<T>(Callable {
        try {
            block.applyThrowing(object : JoroutineScope {
                override fun launch(block: ThrowingRunnable): StructuredTask {
                    val completion = CompletableFuture<Unit>()
                    val threadOrCancelled = AtomicReference<Any?>(null)

                    runningForkCounter.incrementAndGet()
                    val runnable = Runnable {
                        val ownerThread = Thread.currentThread()
                        if (!threadOrCancelled.compareAndSet(null, ownerThread)) {
                            ownerThread.interrupt() // We don't need to decrement runningForkCounter, it happens when CancelledBeforeStarted is set.
                            return@Runnable
                        }

                        try {
                            block.runThrowing()
                        } catch (t: InterruptedException) {
                            // In this situation we aren't entirely sure what's happening, yet.
                            // It's important for us to differentiate between whether only our thread is being canceled
                            // or whether it came from above. We should only rethrow the exception in the latter case.
                            if (forkScope.isCancelled) throw t
                        } finally {
                            decrementForkCounter()
                            completion.complete(Unit)
                        }
                    })
                    return object : StructuredTask {
                        override fun join() {
                            completion.get()
                        }

                        override fun cancel() {
                            val current = threadOrCancelled.get()
                            if (current is Thread) {
                                current.interrupt()
                            } else if (!threadOrCancelled.compareAndSet(null, CancelledBeforeStarted)) {
                                cancel()
                            } else {
                                decrementForkCounter()
                            }
                        }
                    }
                }

                override fun <T> async(block: ThrowingFunction<in JoroutineScope, T>): DeferredTask<T> {
                    val deferred = CompletableFuture<T>()
                    val childTask = launch { scope ->
                        try {
                            deferred.complete(block.applyThrowing(scope))
                        } catch (t: Throwable) {
                            deferred.completeExceptionally(t)
                            throw t
                        }
                    }
                    return object : DeferredTask<T> {
                        override fun join() {
                            childTask.join()
                        }

                        override fun cancel() {
                            childTask.cancel()
                            deferred.cancel(/* mayInterruptIfRunning = */ true)
                        }

                        override fun await(): T = deferred.get()
                    }
                }
            })
        } finally {
            decrementForkCounter()
        }
    })
    while (true) {
        val message = forkMessages.take()
        if (message === StopSignal) break
        val runnable = message as Runnable
        forkScope.fork(Callable { runnable.run() })
    }
    forkScope.join()
    mainBranch.get()
}

fun sleep(millis: Long) {
    try {
        Thread.sleep(millis)
    } catch (e: InterruptedException) {
        Thread.currentThread().interrupt()
        throw e
    }
}

private val Done = Symbol("Done")
private val Initial = Symbol("Initial")

fun <T> resource(resourceProducer: ThrowingFunction<ResourcePasser<T>, ProofYouCalledPass>): Resource<T> = object : Resource<T> {
    override fun <R> use(consumer: ThrowingFunction<in T, R>): R = joroutineScope { scope ->
        /** [Initial] | [Thread] of consumer | [T] */
        val stateOne: AtomicReference<Any?> = AtomicReference(Initial)
        /** [Initial] | [Thread] of producer | [Done] */
        val stateTwo: AtomicReference<Any?> = AtomicReference(Initial)
        scope.launch {
            resourceProducer.applyThrowing(object : ResourcePasser<T> {
                override fun pass(resource: T): ProofYouCalledPass {
                    val producerThread = Thread.currentThread()
                    if (!stateTwo.compareAndSet(Initial, producerThread)) throw IllegalStateException("""
                        Resources must emit only once.
                        The current state is:
                        ${stateOne.get()}
                        And now you are trying to pass:
                        $resource
                    """.trimIndent())
                    val producedBeforeConsumerBlocked = stateOne.compareAndSet(Initial, resource)
                    if (!producedBeforeConsumerBlocked) {
                        // If we lost the race, we need to unblock the consumer waiting for the resource.
                        val threadOfConsumer = stateOne.get()
                        stateOne.set(resource)
                        LockSupport.unpark(threadOfConsumer as Thread)
                    } else {
                        stateOne.set(resource)
                    }
                    while (true) {
                        LockSupport.park()
                        if (stateTwo.get() !== producerThread) break
                        if (producerThread.isInterrupted) throw InterruptedException()
                    }
                    return ProofYouCalledPass.Instance
                }
            })
        }
        val consumerThread = Thread.currentThread()
        if (stateOne.compareAndSet(Initial, consumerThread)) {
            while (true) {
                LockSupport.park()
                if (stateOne.get() !== consumerThread) break
                if (consumerThread.isInterrupted) throw InterruptedException()
            }
        }

        @Suppress("UNCHECKED_CAST")
        consumer.apply(stateOne.get() as T)
            .also {
                val thread = stateTwo.get() as Thread
                stateTwo.set(Done)
                LockSupport.unpark(thread)
            }
    }
}

open class ProofYouCalledPass private constructor() {
    internal object Instance: ProofYouCalledPass()
}

private class Symbol(private val name: String) {
    override fun toString(): String = name
}

private val CancelledBeforeStarted = Symbol("CancelledBeforeStarted")
private val StopSignal = Symbol("StopSignal")
private val NullSignal = Symbol("NullSignal")

internal interface FusableStructuredStream<T> {
    fun fuseBuffered(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Strum<T>
}

private class QueueBackedStructuredStream<T>(
    private val producer: ThrowingConsumer<StructuredStreamElementPasser<T>>,
    private val capacity: Int,
    private val overflowPolicy: ChannelOverflowPolicy
): Strum<T>, FusableStructuredStream<T> {
    override fun fuseBuffered(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Strum<T> =
        QueueBackedStructuredStream(producer, this.capacity + capacity, overflowPolicy)

    override fun forEach(consumer: ThrowingConsumer<in T>) {
        strumInternal(
            producer,
            consumer,
            createTransferQueue = { SynchronousQueue() },
            putInTransferQueue = { it, item -> it.put(item) },
            takeFromTransferQueue = { it.take() },
            createFinishSignal = { }, // Don't await finishing of consumer
            acquireFinishSignal = { }, // Don't await finishing of consumer
            releaseFinishSignal = { }, // Don't await finishing of consumer
        )
    }
}

private class RendezvousStructuredStream<T>(
    private val producer: ThrowingConsumer<StructuredStreamElementPasser<T>>,
): Strum<T>, FusableStructuredStream<T> {
    override fun addCapacity(capacity: Int): Strum<T> =
        if (capacity == 0) this else QueueBackedStructuredStream(producer, capacity)

    override fun forEach(consumer: ThrowingConsumer<in T>) {
        strumInternal(
            producer,
            consumer,
            createTransferQueue = { SynchronousQueue() },
            putInTransferQueue = { it, item -> it.put(item) },
            takeFromTransferQueue = { it.take() },
            createFinishSignal = { Semaphore(0) },
            acquireFinishSignal = { it.acquire() },
            releaseFinishSignal = { it.release() },
        )
    }
}

private inline fun <T, TransferQueue : Queue<Any>, FinishSignal> strumInternal(
    producer: ThrowingConsumer<StructuredStreamElementPasser<T>>,
    consumer: ThrowingConsumer<in T>,
    crossinline createTransferQueue: () -> TransferQueue,
    crossinline putInTransferQueue: (TransferQueue, Any) -> Unit,
    crossinline takeFromTransferQueue: (TransferQueue) -> Any,
    crossinline createFinishSignal: () -> FinishSignal,
    crossinline acquireFinishSignal: (FinishSignal) -> Unit,
    crossinline releaseFinishSignal: (FinishSignal) -> Unit,
) {
    joroutineScope { scope ->
        val itemTransferQueue = createTransferQueue()
        val finishSignal = createFinishSignal()
        scope.launch { childScope ->
            try {
                producer.acceptThrowing(object : StructuredStreamElementPasser<T>, JoroutineScope by childScope {
                    override fun pass(element: T) {
                        putInTransferQueue(itemTransferQueue, element ?: NullSignal)
                        acquireFinishSignal(finishSignal)
                    }
                })
            } finally {
                putInTransferQueue(itemTransferQueue, StopSignal)
            }
        }

        while (true) {
            val item = takeFromTransferQueue(itemTransferQueue)
            if (item === StopSignal) break
            consumer.accept(item.takeUnless { it === NullSignal } as T)
            releaseFinishSignal(finishSignal)
        }
    }
}

interface SharedStrum<out T> : Strum<T> {
    /**
     * Accepts the given [consumer] and passes values into it.
     * To emit values from a shared strum into a specific collector, either `collector.emitAll(strum)` or `collect { ... }`
     * SAM-conversion can be used.
     *
     * **A shared strum never completes**. A call to [Strum.forEach] or any other terminal operator
     * on a shared strum never completes normally.
     *
     * It is guaranteed that, by the time the first suspension happens, [forEach] has already subscribed to the
     * [SharedStrum] and is eligible for receiving emissions.
     *
     * @see [Strum.forEach] for implementation and inheritance details.
     */
    override fun forEach(consumer: ThrowingConsumer<in T>): Nothing
}

interface MutableSharedStrum<T>: SharedStrum<T> {
    /**
     * Emits a [value] to this shared strum, blocking on buffer overflow.
     *
     * This call can block only when the [ChannelOverflowPolicy] strategy is
     * [Block][ChannelOverflowPolicy.Block] **and** there are subscribers collecting this shared strum.
     *
     * If there are no subscribers, the buffer is not used.
     * Instead, the most recently emitted value is simply stored into
     * the replay cache if one was configured, displacing the older elements there,
     * or dropped if no replay cache was configured.
     *
     * See [tryEmit] for a non-blocking variant of this function.
     *
     * This method is **thread-safe** and can be safely invoked from concurrent coroutines without
     * external synchronization.
     */
    fun emit(value: T)

    /**
     * Tries to emit a [value] to this shared strum without blocking. It returns `true` if the value was
     * emitted successfully (see below). When this function returns `false`, it means that a call to a plain [emit]
     * function would block until there is buffer space available.
     *
     * This call can return `false` only when the [ChannelOverflowPolicy] strategy is
     * [Block][ChannelOverflowPolicy.Block] **and** there are subscribers collecting this shared strum.
     *
     * If there are no subscribers, the buffer is not used.
     * Instead, the most recently emitted value is simply stored into
     * the replay cache if one was configured, displacing the older elements there,
     * or dropped if no replay cache was configured. In any case, `tryEmit` returns `true`.
     *
     * This method is **thread-safe** and can be safely invoked from concurrent coroutines without
     * external synchronization.
     */
    fun tryEmit(value: T): Boolean
}

/**
 * Creates a [MutableSharedStrum] with the given configuration parameters.
 *
 * This function throws [IllegalArgumentException] on unsupported values of parameters or combinations thereof.
 *
 * @param replay the number of values replayed to new subscribers (cannot be negative, defaults to zero).
 * @param extraBufferCapacity the number of values buffered in addition to `replay`.
 *   [emit][MutableSharedStrum.emit] does not block while there is a buffer space remaining (optional, cannot be negative, defaults to zero).
 * @param onChannelOverflow configures an [emit][MutableSharedStrum.emit] action on buffer overflow. Optional, defaults to
 *   [blocking][ChannelOverflowPolicy.Block] attempts to emit a value.
 *   Values other than [ChannelOverflowPolicy.Block] are supported only when `replay > 0` or `extraBufferCapacity > 0`.
 *   **Buffer overflow can happen only when there is at least one subscriber that is not ready to accept
 *   the new value.** In the absence of subscribers only the most recent [replay] values are stored and
 *   the buffer overflow behavior is never triggered and has no effect.
 */
@Suppress("UNCHECKED_CAST")
fun <T> MutableSharedStrum(
    replay: Int = 0,
    extraBufferCapacity: Int = 0,
    onChannelOverflow: ChannelOverflowPolicy = ChannelOverflowPolicy.Block,
): MutableSharedStrum<T> {
    require(replay >= 0) { "replay cannot be negative, but was $replay" }
    require(extraBufferCapacity >= 0) { "extraBufferCapacity cannot be negative, but was $extraBufferCapacity" }
    require(replay > 0 || extraBufferCapacity > 0 || onChannelOverflow == ChannelOverflowPolicy.Block) {
        "replay or extraBufferCapacity must be positive with non-default onChannelOverflow strategy $onChannelOverflow"
    }
    val bufferCapacity0 = replay + extraBufferCapacity
    val bufferCapacity = if (bufferCapacity0 < 0) Int.MAX_VALUE else bufferCapacity0 // coerce to MAX_VALUE on overflow
    return object: MutableSharedStrum<T> //, FusableStructuredStream<T> TODO: Implement
    {
        val delegate = SharedStrumImpl<T>(replay, bufferCapacity, onChannelOverflow)

        override fun tryEmit(value: T): Boolean = delegate.tryEmit(value)

        override fun emit(value: T) {
            delegate.emit(value)
        }

        override fun forEach(consumer: ThrowingConsumer<in T>): Nothing {
            delegate.forEach(consumer)
        }

//        override fun addCapacity(capacity: Int): Strum<T> {
//            return fuseSharedStrum(capacity, onChannelOverflow)
//        }
    }
}

private fun <T> JoroutineScope.joroutineScopeDefaultAsyncImplementation(block: ThrowingSupplier<T>): DeferredTask<T> {
    val deferred = CompletableFuture<T>()
    val childTask = launch {
        try {
            deferred.complete(block.getThrowing())
        } catch (t: Throwable) {
            deferred.completeExceptionally(t)
            throw t
        }
    }
    return object : DeferredTask<T> {
        override fun join() {
            childTask.join()
        }

        override fun cancel() {
            childTask.cancel()
            deferred.cancel(/* mayInterruptIfRunning = */ true)
        }

        override fun await(): T = try {
            deferred.get()
        } catch (e: ExecutionException) {
            throw e.cause!!
        }
    }
}

private fun wrongThreadMessage(consumerThread: Thread, alternativeFunctionName: String): String = """
    TLDR; Use `$alternativeFunctionName` instead.
    
    `resource` is optimized for the case that pass is called from the same thread as the consumer thread.
    The consumer thread was:
    $consumerThread
    The producer thread was:
    ${Thread.currentThread()}
    
    To fix this either:
     - Call `pass` from the same thread as the consumer thread.
     - Use `$alternativeFunctionName` instead.
""".trimIndent()
