import ThrowingConsumer.Companion.consumeScoped
import ThrowingFunction.Companion.applyScoped
import com.woutwerkman.joroutines.ChannelOverflowPolicy
import com.woutwerkman.joroutines.Null
import com.woutwerkman.joroutines.SharedStrumImpl
import com.woutwerkman.joroutines.Symbol
import com.woutwerkman.joroutines.unpark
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
     * This function has the following behavior:
     *  - Runs [consumer] for each element in the stream similar to [forEach].
     *  - But each time a new element is passed into this Strum,
     *    the existing [consumer] is canceled and a new one starts.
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

    fun <R> map(function: ThrowingFunction<in T, R>): Strum<R> = strum { producer ->
        forEach { element ->
            producer.pass(function.applyThrowing(element))
        }
    }

    private class FirstFinishedException(val value: Any?) : RuntimeException("Strum was stopped", null, false, false)

    fun first(): T = try {
        forEach { element ->
            throw FirstFinishedException(element)
        }
        throw NoSuchElementException("Strum was empty")
    } catch (e: FirstFinishedException) {
        @Suppress("UNCHECKED_CAST")
        e.value as T
    }

    fun filter(predicate: ThrowingFunction<in T, Boolean>): Strum<T> = strum { producer ->
        forEach { element ->
            if (predicate.applyThrowing(element)) producer.pass(element)
        }
    }

    fun shared(strategy: SharingStrategy, replay: Int): Resource<SharedStrum<T>> =
        sharedInternal(strategy, replay)
}

private sealed class SharingWhileSubscribedState<out T> {
    object NotSubscribed : SharingWhileSubscribedState<Nothing>()
    data class Producing<T>(
        val sharedStrum: MutableSharedStrum<T>,
        val subscriptionCount: Int,
    ) : SharingWhileSubscribedState<T>()
    data class WaitingForCancellation<T>(
        val cancellationTask: StructuredTask,
        val sharedStrumThatMightBeSaved: MutableSharedStrum<T>,
    ) : SharingWhileSubscribedState<T>()
}

fun <T> Strum<T>.sharedInternal(strategy: SharingStrategy, replay: Int): Resource<SharedStrum<T>> = when (strategy) {
    SharingStrategy.Eagerly -> threadCrossingResource { passer ->
        val sharedStrum = mutableSharedStrumWithReplay<T>(replay)
        joroutineScopeControlThread { scope ->
            scope.launch {
                forEach { element -> sharedStrum.emit(element) }
            }
            scope.launch {
                passer.pass(sharedStrum)
            }
        }
    }
    SharingStrategy.Lazily -> threadCrossingResource { passer ->
        val sharedStrum = mutableSharedStrumWithReplay<T>(replay)
        val startedLatch = CountDownLatch(1)
        joroutineScopeControlThread { scope ->
            scope.launch {
                startedLatch.await()
                forEach { element -> sharedStrum.emit(element) }
            }
            scope.launch {
                passer.pass(object: SharedStrum<T> {
                    override fun forEach(consumer: ThrowingConsumer<in T>): Nothing {
                        startedLatch.countDown()
                        sharedStrum.forEach(consumer)
                    }
                })
            }
        }
    }
    is SharingStrategy.WhileSubscribed -> threadCrossingResource(consumeScoped { scope, passer ->
        val taskRef = object {
            @Volatile
            var task: StructuredTask? = null
        }

        val state = AtomicReference<SharingWhileSubscribedState<T>>(SharingWhileSubscribedState.NotSubscribed)

        passer.pass(object: SharedStrum<T> {
            override fun forEach(consumer: ThrowingConsumer<in T>): Nothing {
                var sharedStrum: MutableSharedStrum<T>?
                var cancellationTask: StructuredTask?
                var weAreFirstSubscriber: Boolean
                state.update { oldState ->
                    sharedStrum = null
                    cancellationTask = null
                    weAreFirstSubscriber = false
                    when (oldState) {
                        SharingWhileSubscribedState.NotSubscribed -> {
                            sharedStrum = mutableSharedStrumWithReplay(replay)
                            weAreFirstSubscriber = true
                            SharingWhileSubscribedState.Producing(sharedStrum, subscriptionCount = 1)
                        }
                        is SharingWhileSubscribedState.Producing -> {
                            sharedStrum = oldState.sharedStrum
                            oldState.copy(subscriptionCount = oldState.subscriptionCount + 1)
                        }
                        is SharingWhileSubscribedState.WaitingForCancellation -> {
                            sharedStrum = oldState.sharedStrumThatMightBeSaved
                            // Wooohoo, our chance to be a superhero! Let's save the existing producer from cancellation! :)
                            // First, let's keep track of the thread that we might need to cancel if we succeed in saving the thread!
                            cancellationTask = oldState.cancellationTask
                            // And let's reset the state to be producing into the existing shared strum!
                            SharingWhileSubscribedState.Producing(sharedStrum, subscriptionCount = 1)
                        }
                    }
                }
                cancellationTask?.cancel()
                sharedStrum as MutableSharedStrum // Help the compiler, it couldn't smart cast it to not-null

                if (weAreFirstSubscriber) {
                    taskRef.task = scope.launch {
                        this@sharedInternal.forEach { element ->
                            sharedStrum.emit(element)
                        }
                    }
                }
                try {
                    sharedStrum.forEach(consumer)
                } finally {
                    var areWeLastUnsubscriber: Boolean
                    var cancellationTaskWeShouldStart: StructuredTaskWithDelayedStart?
                    var task: StructuredTask?
                    state.update { oldState ->
                        task = null
                        cancellationTaskWeShouldStart = null
                        areWeLastUnsubscriber = false
                        when (oldState) {
                            is SharingWhileSubscribedState.WaitingForCancellation,
                            SharingWhileSubscribedState.NotSubscribed -> error("Impossible state")
                            is SharingWhileSubscribedState.Producing -> {
                                val oldSubscriptionCount = oldState.subscriptionCount
                                if (oldSubscriptionCount == 1) {
                                    areWeLastUnsubscriber = true
                                    if (strategy.timeToWaitBeforeCancellingAfterAllSubscribersUnsubscribe.isZero) {
                                        // We need to fetch the task as part of the atomic set operation
                                        // Doing it after would be a race condition.
                                        task = taskRef.task
                                        SharingWhileSubscribedState.NotSubscribed
                                    } else SharingWhileSubscribedState.WaitingForCancellation(
                                        scope.unstartedLaunch {
                                            sleep(strategy.timeToWaitBeforeCancellingAfterAllSubscribersUnsubscribe)
                                            var taskToCancel: StructuredTask?
                                            state.update { oldState ->
                                                taskToCancel = null
                                                when (oldState) {
                                                    SharingWhileSubscribedState.NotSubscribed ->
                                                        return@unstartedLaunch // Our cancellation got saved, and then it got canceled again.
                                                    is SharingWhileSubscribedState.Producing ->
                                                        return@unstartedLaunch // Our cancellation got saved! We can abort mission
                                                    is SharingWhileSubscribedState.WaitingForCancellation -> {
                                                        // We need to fetch the task as part of the atomic set operation
                                                        // Doing it after would be a race condition.
                                                        taskToCancel = taskRef.task
                                                        SharingWhileSubscribedState.NotSubscribed
                                                    }
                                                }
                                            }
                                            // We only reach here if we successfully claimed the cancellation, and noone saved it.
                                            // So we can cancel the running task.
                                            taskToCancel?.cancel()
                                        }.also { cancellationTaskWeShouldStart = it },
                                        oldState.sharedStrum,
                                    )
                                } else oldState.copy(subscriptionCount = oldSubscriptionCount - 1)
                            }
                        }
                    }
                    if (areWeLastUnsubscriber) {
                        if (strategy.timeToWaitBeforeCancellingAfterAllSubscribersUnsubscribe.isZero) {
                            state.set(SharingWhileSubscribedState.NotSubscribed)
                            task!!.cancel()
                        } else {
                            cancellationTaskWeShouldStart!!.start()
                        }
                    }
                }
            }
        })
    })
}

private fun <T> mutableSharedStrumWithReplay(replay: Int): MutableSharedStrum<T> = MutableSharedStrum<T>(
    replay,
    extraBufferCapacity = replay.coerceAtLeast(Channel.DefaultCapacity) - replay,
    onChannelOverflow = ChannelOverflowPolicy.Block,
)

sealed class SharingStrategy {
    data object Eagerly : SharingStrategy()
    data object Lazily : SharingStrategy()
    data class WhileSubscribed @JvmOverloads constructor(
        val timeToWaitBeforeCancellingAfterAllSubscribersUnsubscribe: Duration = Duration.ZERO,
    ): SharingStrategy()
}

interface StructuredStreamElementPasser<T> {
    fun pass(element: T)
}

fun <T> strum(producer: ThrowingConsumer<StructuredStreamElementPasser<T>>): Strum<T> = object: Strum<T> {
    override fun forEach(consumer: ThrowingConsumer<in T>) {
        val thread = Thread.currentThread()
        producer.acceptThrowing(object: StructuredStreamElementPasser<T> {
            override fun pass(element: T) {
                if (thread !== Thread.currentThread()) throw IllegalStateException("""
                    |Illegal thread for passing elements.
                    |${wrongThreadMessage(consumerThread = thread, alternativeFunctionName = "channelStrum")}
                """.trimMargin())
                consumer.acceptThrowing(element)
            }
        })
    }
}
fun <T> channelStrum(producer: ThrowingConsumer<StructuredStreamElementPasser<T>>): Strum<T> =
    ChannelBackedStructuredStream(producer, 64, overflowPolicy = ChannelOverflowPolicy.Block)

interface Resource<out T> {
    fun <R> use(consumer: ThrowingFunction<in T, R>): R
}

interface ResourcePasser<T> {
    /** Passes the resource produced by a producer to a resource consumer */
    fun pass(resource: T)
}

interface JoroutineScope {
    fun launch(block: ThrowingRunnable): StructuredTask
    fun unstartedLaunch(block: ThrowingRunnable): StructuredTaskWithDelayedStart =
        joroutineScopeDefaultLaunchUnstartedImplementation(block)
    fun <T> async(block: ThrowingSupplier<T>): DeferredTask<T> = joroutineScopeDefaultAsyncImplementation(block)
}

interface StructuredTask {
    fun join()
    fun cancel()
}

interface StructuredTaskWithDelayedStart : StructuredTask {
    fun start()
}

interface DeferredTask<T>: StructuredTask {
    fun await(): T
}

fun <T> withTimeout(timeoutMillis: Long, block: ThrowingFunction<in JoroutineScope, T>): T = joroutineScopeInternal(
    { joiner ->
        StructuredTaskScope.open(joiner) { config ->
            config
                .withTimeout(Duration.ofMillis(timeoutMillis))
                .withThreadFactory(threadFactoryValue.orElse(Thread.ofVirtual().factory()))
        }
    },
    block,
)

fun awaitInterruption(): Nothing {
    while (!Thread.currentThread().isInterrupted) LockSupport.park()
    throw InterruptedException()
}

val threadFactoryValue: ScopedValue<ThreadFactory> = ScopedValue.newInstance()

fun <T> joroutineScope(block: ThrowingFunction<in JoroutineScope, T>): T =
    joroutineScopeInternal(scope = { joiner ->
        StructuredTaskScope.open(
            joiner,
            threadFactoryValue
                .orElseNull()
                ?.let { threadFactory -> { it.withThreadFactory(threadFactory) } }
                ?: { it },
        )
    }, block)

/**
 * Runs [block] with the guarantee that this will not be interrupted.
 * Please be aware that sadly this implementation too can clear the interrupted flag during execution.
 * The only guarantee is that if the thread running this function is interrupted before or during this function,
 * then the interrupted flag will be set to true when this function returns.
 * But there is no guarantee about the flag during the execution of the function.
 */
fun <T> nonInterruptible(block: ThrowingSupplier<T>): T {
    val interruptibleParkedThread = Thread.currentThread()
    val refs = object {
        @Volatile var result: Any? = Initial
        @Volatile var exception: Throwable? = null
    }
    threadFactoryValue.launchUnstructured  {
        try {
            refs.result = block.getThrowing()
        } catch (e: Throwable) {
            refs.exception = e
        }
        interruptibleParkedThread.unpark()
    }
    nonInterruptibleParkByClearingFlagsAndRestoringWhile { refs.result == Initial && refs.exception == null }
    refs.exception?.let { throw it }
    @Suppress("UNCHECKED_CAST")
    return refs.result as T
}

/**
 * Optimized version of [nonInterruptible] for the case that [atomicOperation] is an atomic operation.
 *
 * It will try running [atomicOperation] on the current thread [repetitions] number of times
 * before it falls back to [nonInterruptible].
 */
@JvmOverloads
fun <T> nonInterruptibleAtomic(repetitions: Int = 1, atomicOperation: ThrowingSupplier<T>): T {
    var repetitions = repetitions
    var wasInterrupted = false
    try {
        while (true) {
            if (repetitions-- <= 0) return nonInterruptible(atomicOperation)
            try {
                if (Thread.interrupted()) wasInterrupted = true
                return atomicOperation.getThrowing()
            } catch (e: InterruptedException) {
                continue
            }
        }
    } finally {
        if (wasInterrupted) Thread.currentThread().interrupt()
    }
}

/**
 * An optimized version of [joroutineScope] that inherits all limitations from [StructuredTaskScope].
 * In this scope, [JoroutineScope.launch], [JoroutineScope.async], and [StructuredTask.join]
 * must be called from the "control thread", which is the caller thread, which is the thread that runs [block].
 */
fun <T> joroutineScopeControlThread(block: ThrowingFunction<in JoroutineScope, T>): T =
    mainThreadOptimizedJoroutineScopeInternal(createNewStructuredTaskScope(), block)

internal inline fun <T> joroutineScopeInternal(
    scope: (StructuredTaskScope.Joiner<Any?, Void>) -> StructuredTaskScope<Any?, Any>,
    block: ThrowingFunction<in JoroutineScope, T>,
): T {
    val forkMessages = Channel.unlimited<Runnable>()
    val delegate = StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow<Any?>()
    return joroutineScopeInternal(
        scope(
            object : StructuredTaskScope.Joiner<Any?, Void> by delegate {
                override fun onComplete(subtask: StructuredTaskScope.Subtask<out Any?>?): Boolean =
                    delegate.onComplete(subtask).also {
                        if (it) forkMessages.close()
                    }

                override fun onFork(subtask: StructuredTaskScope.Subtask<out Any?>?): Boolean = delegate.onFork(subtask)

                override fun result(): Void? = delegate.result()
            }
//            StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow<Any?>(),
        ),
        forkMessages,
        block,
    )
}

internal fun <T> joroutineScopeInternal(
    scope: StructuredTaskScope<Any?, Any>,
    forkMessages: Channel<Runnable>,
    block: ThrowingFunction<in JoroutineScope, T>,
): T = scope.use { forkScope ->
    val runningForkCounter = AtomicInteger(1) // Start at 1 to account for main branch

    fun decrementForkCounter() {
        if (runningForkCounter.decrementAndGet() == 0) {
            nonInterruptibleAtomic(5) { forkMessages.close() }
        }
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
                            // And yes, technically checking isCancelled is always a race condition in threads.
                            // Because threads might have cleared their own flag, even though they are cancelling.
                            // But luckily, we don't care about false negatives.
                            if (forkScope.isCancelled) throw t
                        } catch (t: Throwable) {
                            runningForkCounter.set(-1) // We claim cancellation of the task
                            forkMessages.close()
                            throw t
                        } finally {
                            decrementForkCounter()
                            completion.complete(Unit)
                        }
                    }

                    forkMessages.send(runnable)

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
            })
        } finally {
            decrementForkCounter()
        }
    })
    forkMessages.strum().forEach { runnable ->
        forkScope.fork(Callable { runnable.run() })
    }

    try {
        forkScope.join()
    } catch (e: StructuredTaskScope.FailedException) {
        throw e.cause!!
    }
    mainBranch.get()
}

@Suppress("UNCHECKED_CAST")
private fun <T> ScopedValue<T>.orElseNull(): T? =
    (this as ScopedValue<Any?>).orElse(Null)?.takeIf { it != Null } as T?

fun <T> mainThreadOptimizedJoroutineScopeInternal(
    scope: StructuredTaskScope<Any?, Any>,
    block: ThrowingFunction<in JoroutineScope, T>,
): T = scope.use { forkScope ->
    block.applyThrowing(object : JoroutineScope {
        override fun launch(block: ThrowingRunnable): StructuredTask {
            val completion = CompletableFuture<Unit>()
            val threadOrCancelled = AtomicReference<Any?>(null)

            scope.fork<Any?> {
                val ownerThread = Thread.currentThread()
                if (!threadOrCancelled.compareAndSet(null, ownerThread)) {
                    completion.complete(Unit)
                    return@fork
                }

                try {
                    block.runThrowing()
                } catch (t: InterruptedException) {
                    // In this situation we aren't entirely sure what's happening, yet.
                    // It's important for us to differentiate between whether only our thread is being canceled
                    // or whether it came from above. We should only rethrow the exception in the latter case.
                    if (forkScope.isCancelled) throw t
                } finally {
                    completion.complete(Unit)
                }
            }

            return object : StructuredTask {
                override fun join() {
                    completion.get()
                }

                override tailrec fun cancel() {
                    val current = threadOrCancelled.get()
                    if (current is Thread) {
                        current.interrupt()
                    } else if (!threadOrCancelled.compareAndSet(null, CancelledBeforeStarted)) {
                        cancel()
                    }
                }
            }
        }
    }).also { forkScope.join() }
}

fun sleep(millis: Long) {
    try {
        Thread.sleep(millis)
    } catch (e: InterruptedException) {
        Thread.currentThread().interrupt()
        throw e
    }
}

fun sleep(duration: Duration) {
    sleep(duration.toMillis())
}

private val Done = Symbol("Done")
internal val Initial = Symbol("Initial")

fun <T> resource(resourceProducer: ThrowingConsumer<ResourcePasser<T>>): Resource<T> = object : Resource<T> {
    override fun <R> use(consumer: ThrowingFunction<in T, R>): R {
        val thread = Thread.currentThread()
        var result: Any? = Initial
        resourceProducer.acceptThrowing(object : ResourcePasser<T> {
            override fun pass(resource: T) {
                if (thread != Thread.currentThread()) throw IllegalStateException("""
                    |Illegal thread for passing resource.
                    |${wrongThreadMessage(consumerThread = thread, alternativeFunctionName = "threadCrossingResource")}
                """.trimMargin())
                else if (result !== Initial) throw IllegalStateException("""
                    Resources must be produced (by calling pass) only once.
                    The second resource you tried to pass was:
                    $resource
                """.trimIndent())
                else {
                    result = consumer.applyThrowing(resource)
                }
            }
        })
        if (result == Initial) throw IllegalStateException("`resource` producer MUST call `pass`")
        @Suppress("UNCHECKED_CAST")
        return result as R
    }
}

fun <T> threadCrossingResource(resourceProducer: ThrowingConsumer<ResourcePasser<T>>): Resource<T> = object : Resource<T> {
    override fun <R> use(consumer: ThrowingFunction<in T, R>): R {
        var result: Any? = Initial
        joroutineScopeControlThread { scope ->
            /** [Initial] | [Thread] of consumer | [T] */
            val stateOne: AtomicReference<Any?> = AtomicReference(Initial)
            /** [Initial] | [Thread] of producer | [Done] */
            val stateTwo: AtomicReference<Any?> = AtomicReference(Initial)
            scope.launch {
                resourceProducer.acceptThrowing(object : ResourcePasser<T> {
                    override fun pass(resource: T) {
                        val producerThread = Thread.currentThread()
                        if (!stateTwo.compareAndSet(Initial, producerThread)) throw IllegalStateException("""
                            Resources must be produced (by calling pass) only once.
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
                    }
                })
            }
            scope.launch {
                val consumerThread = Thread.currentThread()
                if (stateOne.compareAndSet(Initial, consumerThread)) {
                    while (true) {
                        LockSupport.park()
                        if (stateOne.get() !== consumerThread) break
                        if (consumerThread.isInterrupted) throw InterruptedException()
                    }
                }

                @Suppress("UNCHECKED_CAST")
                result = consumer.apply(stateOne.get() as T)
                    .also {
                        val thread = stateTwo.get() as Thread
                        stateTwo.set(Done)
                        LockSupport.unpark(thread)
                    }
            }
        }
        @Suppress("UNCHECKED_CAST")
        return result as R
    }
}

private val CancelledBeforeStarted = Symbol("CancelledBeforeStarted")
internal val StopSignal = Symbol("StopSignal")

internal interface FusableStructuredStream<T> {
    fun fuseBuffered(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Strum<T>
}

private class ChannelBackedStructuredStream<T>(
    private val producer: ThrowingConsumer<StructuredStreamElementPasser<T>>,
    private val capacity: Int,
    private val overflowPolicy: ChannelOverflowPolicy
): Strum<T>, FusableStructuredStream<T> {
    override fun fuseBuffered(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Strum<T> =
        ChannelBackedStructuredStream(producer, this.capacity + capacity, overflowPolicy)

    override fun forEach(consumer: ThrowingConsumer<in T>) {
        joroutineScopeControlThread { scope ->
            val itemTransferQueue = Channel.create<T>(capacity, overflowPolicy)
            scope.launch {
                try {
                    producer.acceptThrowing(object : StructuredStreamElementPasser<T> {
                        override fun pass(element: T) {
                            itemTransferQueue.send(element)
                        }
                    })
                } finally {
                    itemTransferQueue.close()
                }
            }

            itemTransferQueue.strum().forEach(consumer)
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
     * This method is **thread-safe** and can be safely invoked from concurrent threads without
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
     * This method is **thread-safe** and can be safely invoked from concurrent threads without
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

private fun JoroutineScope.joroutineScopeDefaultLaunchUnstartedImplementation(
    block: ThrowingRunnable,
): StructuredTaskWithDelayedStart = object : StructuredTaskWithDelayedStart {
    private val task = lazy { launch(block) }
    override fun join() {
        task.value.join()
    }

    override fun cancel() {
        task.value.cancel()
    }

    override fun start() {
        task.value
    }
}

/** Yes... Messing with the flags is a big yuckity yuck, but I don't see another way */
private inline fun nonInterruptibleParkByClearingFlagsAndRestoringWhile(condition: () -> Boolean) {
    var wasInterrupted = false
    val currentThread = Thread.currentThread()
    do {
        if (Thread.interrupted()) wasInterrupted = true
        LockSupport.park()
    } while (condition())
    if (wasInterrupted) currentThread.interrupt()
}

private fun createNewStructuredTaskScope(): StructuredTaskScope<Any?, in Any> = StructuredTaskScope.open(
    StructuredTaskScope.Joiner.awaitAllSuccessfulOrThrow(),
    threadFactoryValue
        .orElseNull()
        ?.let { threadFactory -> { it.withThreadFactory(threadFactory) } }
        ?: { it },
)

internal fun ScopedValue<ThreadFactory>.launchUnstructured(block: Runnable): Thread =
    orElse(Thread.ofVirtual().factory()).newThread(block).also { it.start() }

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
