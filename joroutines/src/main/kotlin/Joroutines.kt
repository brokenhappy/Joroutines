import java.time.Duration
import java.util.Queue
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Semaphore
import java.util.concurrent.StructuredTaskScope
import java.util.concurrent.SynchronousQueue
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/**
 * Represents a STRUctured STReaM. A Stream, but it's compatible with structured concurrency.
 */
interface Strum<out T> {
    fun interface StructuredStreamConsumer<in T> {
        fun accept(value: T)
    }

    fun forEach(consumer: StructuredStreamConsumer<T>)

    /**
     * Runs [consumer] for each element in the stream similar to [forEach].
     */
    fun forEachLatest(consumer: StructuredStreamConsumer<T>) {
        joroutineScope {
            var job: StructuredTask? = null
            forEach {
                job?.cancel()
                job?.join()
                job = launch {
                    consumer.accept(it)
                }
            }
        }
    }
}

interface StructuredStreamElementPasser<T>: JoroutineScope {
    fun pass(element: T)
}

fun <T> strum(producer: StructuredStreamElementPasser<T>.() -> Unit): Strum<T> = RendezvousStructuredStream(producer)
fun <T> channelStrum(producer: StructuredStreamElementPasser<T>.() -> Unit): Strum<T> =
    QueueBackedStructuredStream(producer, 0)

interface Resource<out T> {
    fun interface ResourceConsumer<in T> {
        fun consume(value: T)
    }

    fun use(consumer: ResourceConsumer<T>)
}

interface ResourcePasser<T>: JoroutineScope {
    /** Passes the resource produced by a producer to a resource consumer */
    fun pass(resource: T): ProofYouCalledPass
}

interface JoroutineScope {
    fun launch(block: JoroutineScope.() -> Unit): StructuredTask
    fun <T> async(block: JoroutineScope.() -> T): DeferredTask<T>
}

interface StructuredTask {
    fun join()
    fun cancel()
}
interface DeferredTask<T>: StructuredTask {
    fun await(): T
}

fun <T> withTimeout(timeoutMillis: Long, block: JoroutineScope.() -> T): T = joroutineScopeInternal(
    StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow()) { config ->
        config.withTimeout(Duration.ofMillis(timeoutMillis))
    },
    block,
)

fun awaitInterruption(): Nothing {
    sleep(Long.MAX_VALUE)
    throw AssertionError("Should never be reached")
}

fun <T> joroutineScope(block: JoroutineScope.() -> T): T =
    joroutineScopeInternal(StructuredTaskScope.open(StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow()), block)

fun <T> joroutineScopeInternal(
    scope: StructuredTaskScope<Any?, Any>,
    block: JoroutineScope.() -> T,
): T = scope.use { forkScope ->
    val forkMessages = ArrayBlockingQueue<Any>(8)
    val runningForkCounter = AtomicInteger(1) // Start at 1 to account for main branch

    fun decrementForkCounter() {
        val newNum = runningForkCounter.decrementAndGet()
        if (newNum == 0) forkMessages.put(StopSignal)
    }

    val mainBranch = forkScope.fork<T>(Callable {
        try {
            block(object : JoroutineScope {
                override fun launch(block: JoroutineScope.() -> Unit): StructuredTask {
                    val completion = CompletableFuture<Unit>()
                    val threadOrCancelled = AtomicReference<Any?>(null)

                    runningForkCounter.incrementAndGet()
                    forkMessages.put(Runnable {
                        val ownerThread = Thread.currentThread()
                        if (!threadOrCancelled.compareAndSet(null, ownerThread)) {
                            ownerThread.interrupt() // We don't need to decrement runningForkCounter, it happens when CancelledBeforeStarted is set.
                            return@Runnable
                        }

                        try {
                            joroutineScope { block() }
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

                override fun <T> async(block: JoroutineScope.() -> T): DeferredTask<T> {
                    val deferred = CompletableFuture<T>()
                    val childTask = launch {
                        try {
                            deferred.complete(block())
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

fun <T> resource(resourceProducer: ResourcePasser<T>.() -> ProofYouCalledPass): Resource<T> = object : Resource<T> {
    override fun use(consumer: Resource.ResourceConsumer<T>) {
        var consumerException: Throwable? = null
        try {
            joroutineScope {
                val passFuture = CompletableFuture<T>()
                val finishFuture = CompletableFuture<Unit>()
                launch {
                    val childScope = this
                    try {
                        resourceProducer(object : ResourcePasser<T>, JoroutineScope by childScope {
                            override fun pass(resource: T): ProofYouCalledPass {
                                if (passFuture.isDone) throw IllegalStateException("""
                                    Resources must emit only once.
                                    Once you have passed:
                                    $passFuture.get()
                                    And now you are trying to pass:
                                    $resource
                                """.trimIndent())
                                passFuture.complete(resource)
                                finishFuture.get()
                                return ProofYouCalledPass.Instance
                            }
                        })
                    } catch (e: Throwable) {
                        passFuture.completeExceptionally(e)
                        throw e
                    }
                }
                try {
                    consumer.consume(passFuture.get())
                    finishFuture.complete(Unit)
                } catch (e: Throwable) {
                    consumerException = e
                    finishFuture.completeExceptionally(e)
                    throw e
                }
            }
        } catch (e: Throwable) {
            // If consumer threw an exception, propagate that directly instead of the wrapped version
            consumerException?.let { throw it }
            throw e
        }
    }
}

open class ProofYouCalledPass private constructor() {
    internal object Instance: ProofYouCalledPass()
}

private val CancelledBeforeStarted = object {}

private val StopSignal = object {}
private val NullSignal = object {}

private interface FusableStructuredStream<T> {
    fun withNewCapacity(capacity: Int): Strum<T>
}

private class QueueBackedStructuredStream<T>(
    private val producer: StructuredStreamElementPasser<T>.() -> Unit,
    private val capacity: Int,
): Strum<T>, FusableStructuredStream<T> {
    override fun withNewCapacity(capacity: Int): Strum<T> = when (capacity) {
        0 -> RendezvousStructuredStream(producer)
        this.capacity -> this
        else -> QueueBackedStructuredStream(producer, capacity)
    }

    override fun forEach(consumer: Strum.StructuredStreamConsumer<T>) {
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
    private val producer: StructuredStreamElementPasser<T>.() -> Unit,
): Strum<T>, FusableStructuredStream<T> {
    override fun withNewCapacity(capacity: Int): Strum<T> =
        if (capacity == 0) this else QueueBackedStructuredStream(producer, capacity)

    override fun forEach(consumer: Strum.StructuredStreamConsumer<T>) {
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
    noinline producer: StructuredStreamElementPasser<T>.() -> Unit,
    consumer: Strum.StructuredStreamConsumer<T>,
    crossinline createTransferQueue: () -> TransferQueue,
    crossinline putInTransferQueue: (TransferQueue, Any) -> Unit,
    crossinline takeFromTransferQueue: (TransferQueue) -> Any,
    crossinline createFinishSignal: () -> FinishSignal,
    crossinline acquireFinishSignal: (FinishSignal) -> Unit,
    crossinline releaseFinishSignal: (FinishSignal) -> Unit,
) {
    joroutineScope {
        val itemTransferQueue = createTransferQueue()
        val finishSignal = createFinishSignal()
        launch {
            val childScope = this
            try {
                producer(object : StructuredStreamElementPasser<T>, JoroutineScope by childScope {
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