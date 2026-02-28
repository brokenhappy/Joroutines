
import com.softwaremill.jox.ChannelDone
import com.softwaremill.jox.ChannelError
import com.woutwerkman.joroutines.ChannelOverflowPolicy
import com.woutwerkman.joroutines.Null
import com.woutwerkman.joroutines.Symbol
import com.woutwerkman.joroutines.unpark
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind
import kotlin.contracts.contract
import com.softwaremill.jox.Channel as JoxChannel

interface SendChannel<in E> {
    fun send(element: E)
    fun close(cause: Throwable?): Boolean
    fun close(): Boolean = close(null)
}

/**
 * Receiver's interface to a [Channel].
 *
 * Combined, [SendChannel] and [ReceiveChannel] define the complete [Channel] interface.
 */
interface ReceiveChannel<out E> {
    fun receive(): E
    fun close(cause: Throwable?): Boolean
    fun strum(): Strum<E> = strum { producer ->
        try {
            while (true) {
                producer.pass(receive())
            }
        } catch (_: Channel.ChannelClosedException) {
            // No problem, let's finish up!
        }
    }
}

interface Channel<E> : SendChannel<E>, ReceiveChannel<E> {
    class ChannelClosedException(cause: Throwable?) : RuntimeException("Channel finished", cause)
    companion object {
        internal val DefaultCapacity = 64

        @JvmStatic
        fun <T> create(capacity: Int): Channel<T> {
            require(capacity >= 0) { "Channel capacity must be non-negative, but was $capacity" }
            return create(capacity, ChannelOverflowPolicy.Block)
        }

        @JvmStatic
        fun <T> create(): Channel<T> = create(DefaultCapacity)

        @JvmStatic
        fun <T> create(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Channel<T> = when (overflowPolicy) {
            ChannelOverflowPolicy.Block -> JoxChannelBackedImpl(capacity)
            else if (capacity < 1) -> throw IllegalStateException("" +
                "For unlimited capacity or Rendezvous behavior, it does not make sense to specify an overflow policy."
            )
            ChannelOverflowPolicy.DropOldest if (capacity == 1) -> SingleCapacityDropOldestChannel()
            else -> DropOldestOrLatestChannel(capacity, overflowPolicy)
        }

        @JvmStatic
        fun <T> rendezvous(): Channel<T> = create(0)

        @JvmStatic
        fun <T> unlimited(): Channel<T> = JoxChannelBackedImpl(joxUnlimitedCapacity)
    }
}

private const val joxUnlimitedCapacity = -1

private class JoxChannelBackedImpl<T>(capacity: Int): Channel<T> {
    val delegate: JoxChannel<Any?> = JoxChannel.newBufferedChannel(capacity)

    override fun send(element: T) {
        when (val result = delegate.sendOrClosed(element ?: Null)) {
            null -> { /* Success! */ }
            is ChannelDone -> throw Channel.ChannelClosedException(null)
            is ChannelError -> throw result.cause ?: Channel.ChannelClosedException(null)
            else -> throw IllegalStateException("Channel closed for unknown reason")
        }
    }

    override fun close(cause: Throwable?): Boolean = delegate.errorOrClosed(cause) == null

    @Suppress("UNCHECKED_CAST")
    override fun receive(): T = receiveOrWhenDone { throw Channel.ChannelClosedException(null) }

    override fun strum(): Strum<T> = strum { producer ->
        while (true) {
            producer.pass(receiveOrWhenDone { break })
        }
    }

    @Suppress("UNCHECKED_CAST")
    private inline fun receiveOrWhenDone(actionToDoWhenDone: () -> Nothing): T =
        when (val result = delegate.receiveOrClosed()) {
            is ChannelDone -> actionToDoWhenDone()
            is ChannelError -> throw result.cause ?: actionToDoWhenDone()
            else -> result.takeUnless { it === Null } as T
        }
}

private val Empty = Symbol("Empty")

/** Optimized [ChannelOverflowPolicy.DropOldest] Channel with capacity = 1 */
private class SingleCapacityDropOldestChannel<T>: Channel<T> {
    private class ExceptionThrown(val cause: Throwable)
    private val state = AtomicReference<Any?/** [T] | [Empty] | [Thread] | [StopSignal] | [ExceptionThrown] */>(Empty)

    override fun send(element: T) {
        var threadToUnpark: Thread? = null
        state.update {
            when {
                it is ExceptionThrown -> throw it.cause
                it === StopSignal -> throw Channel.ChannelClosedException(null)
                else -> {
                    threadToUnpark = it as? Thread
                    element
                }
            }
        }
        threadToUnpark?.unpark()
    }

    override fun close(cause: Throwable?): Boolean {
        var threadToUnpark: Thread? = null
        var wasStopped: Boolean
        state.update {
            if (it is ExceptionThrown) throw it.cause
            threadToUnpark = it as? Thread
            wasStopped = it === StopSignal
            StopSignal
        }
        threadToUnpark?.unpark()
        return wasStopped
    }

    override fun receive(): T {
        val result = receiveNextElementOrStopSignal()
        @Suppress("UNCHECKED_CAST")
        return when {
            result === StopSignal -> throw Channel.ChannelClosedException(null)
            else -> result as T
        }
    }

    override fun strum(): Strum<T> = strum { producer ->
        while (true) {
            val result = receiveNextElementOrStopSignal()
            @Suppress("UNCHECKED_CAST")
            producer.pass(when {
                result === StopSignal -> break
                else -> result as T
            })
        }
    }

    /** returns [T] | [StopSignal] */
    private fun receiveNextElementOrStopSignal(): Any? {
        // This lock naturally preserves semantics of how a single dropping capacity channel works
        // Because the use cases of this type of channel almost exclusively have only a single consumer,
        // it's most likely going to get optimized away.
        return synchronized(this) {
            var takenElement: T? = null
            var thread: Thread? = null
            state.update {
                when {
                    it is ExceptionThrown -> throw it.cause
                    it === StopSignal -> return StopSignal
                    it === Empty -> {
                        thread = Thread.currentThread()
                        thread
                    }
                    // Can't be a thread, because we are inside a lock. So it must be T
                    else -> {
                        @Suppress("UNCHECKED_CAST")
                        takenElement = it as T
                        Empty
                    }
                }
            }
            if (thread == null) {
                @Suppress("UNCHECKED_CAST")
                takenElement as T
            } else {
                var takenElement: T
                while (true) {
                    LockSupport.park()
                    state.update {
                        when {
                            it === thread -> continue // Continue sleeping, it was just a spurious wakeup
                            it is ExceptionThrown -> throw it.cause
                            it === StopSignal -> return StopSignal
                            // Can't be a thread, because we are inside a lock. So it must be T
                            else -> {
                                @Suppress("UNCHECKED_CAST")
                                takenElement = it as T
                                Empty
                            }
                        }
                    }
                    break /** Only happens when [takenElement] was set */
                }
                takenElement
            }
        }
    }
}

/** Extremely unoptimized Channel with [ChannelOverflowPolicy.DropOldest] or [ChannelOverflowPolicy.DropLatest] semantics */
private class DropOldestOrLatestChannel<T>(
    private val capacity: Int,
    private val overflowPolicy: ChannelOverflowPolicy,
): Channel<T> {
        private val buffer = arrayOfNulls<Any?>(capacity)
        private var head = 0
        private var tail = 0
        private var size = 0

        /**
         * Can be:        [Nothing?]   | [StopSignal] | [Throwable]
         * State meaning: ^ Open       | ^ Closed    | ^ Error
         */
        private var closeState: Any? = null

        private val lock = ReentrantLock()
        private val notEmpty = lock.newCondition()

        override fun send(element: T) {
            lock.withLock {
                closeState?.throwClosedState()

                if (size == capacity) {
                    when (overflowPolicy) {
                        ChannelOverflowPolicy.DropLatest -> return
                        ChannelOverflowPolicy.DropOldest -> {
                            head = (head + 1) % capacity
                            size--
                        }
                        ChannelOverflowPolicy.Block -> throw IllegalStateException("Must not reach here")
                    }
                }

                buffer[tail] = element
                tail = (tail + 1) % capacity
                size++

                notEmpty.signal()
            }
        }

        override fun receive(): T = lock.withLock {
            while (size == 0) {
                closeState?.throwClosedState()
                notEmpty.await()
            }

            if (closeState != null && closeState !== StopSignal) throw closeState as Throwable

            @Suppress("UNCHECKED_CAST")
            val element = buffer[head] as T
            buffer[head] = null

            head = (head + 1) % capacity
            size--

            element
        }

    private fun Any.throwClosedState(): Nothing =
        throw if (this !== StopSignal) this as Throwable else Channel.ChannelClosedException(null)

    override fun close(cause: Throwable?): Boolean = lock.withLock {
            if (cause == null && closeState == StopSignal) false
            else {
                if (closeState != StopSignal && cause != null) {
                    (closeState as Throwable).addSuppressed(cause)
                }
                closeState = cause ?: StopSignal
                // Wake up ALL blocked receivers so they can evaluate the closed state
                notEmpty.signalAll()
                true
            }
        }
}


@OptIn(ExperimentalContracts::class)
internal inline fun <T> AtomicReference<T>.update(transform: (T) -> T) {
    contract {
        callsInPlace(transform, InvocationKind.AT_LEAST_ONCE)
    }
    while (true) {
        val old = get()
        val newValue = transform(old)
        if (compareAndSet(old, newValue)) break
    }
}
