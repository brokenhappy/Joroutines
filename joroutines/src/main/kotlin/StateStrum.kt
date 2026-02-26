import com.woutwerkman.joroutines.ChannelOverflowPolicy
import com.woutwerkman.joroutines.StateStrumImpl
import kotlin.contracts.ExperimentalContracts
import kotlin.contracts.InvocationKind
import kotlin.contracts.contract

/**
 * A hot Strum that shares the current state and updates to all collectors.
 * Similar to Kotlin's StateFlow.
 */
interface StateStrum<out T> : Strum<T> {
    /** Returns the current state value */
    fun get(): T
}

/**
 * A hot Strum that can update state and shares the current state and updates to all collectors.
 * Similar to Kotlin's MutableStateFlow.
 */
interface MutableStateStrum<T> : StateStrum<T> {
    /** Sets the current state value */
    fun set(value: T)

    /**
     * Atomically compares the current value with [expect] and sets it to [update] if they are equal.
     * Returns true if the value was updated.
     */
    fun compareAndSet(expect: T, update: T): Boolean

    /**
     * Updates the value atomically using the specified [function] of its value.
     * [function] may be evaluated multiple times if value is being concurrently updated.
     */
    fun update(function: ThrowingFunction<T, T>) {
        while (true) {
            val prevValue = get()
            val nextValue = function.apply(prevValue)
            if (compareAndSet(prevValue, nextValue)) return
        }
    }

    /**
     * Updates the value atomically using the specified [function] of its value, and returns the new value.
     * [function] may be evaluated multiple times if value is being concurrently updated.
     */
    fun updateAndGet(function: ThrowingFunction<T, T>): T {
        while (true) {
            val prevValue = get()
            val nextValue = function.apply(prevValue)
            if (compareAndSet(prevValue, nextValue)) return nextValue
        }
    }

    /**
     * Updates the value atomically using the specified [function] of its value, and returns the prior value.
     * [function] may be evaluated multiple times if value is being concurrently updated.
     */
    fun getAndUpdate(function: ThrowingFunction<T, T>): T {
        while (true) {
            val prevValue = get()
            val nextValue = function.apply(prevValue)
            if (compareAndSet(prevValue, nextValue)) return prevValue
        }
    }
}

@OptIn(ExperimentalContracts::class)
internal inline fun <T> MutableStateStrum<T>.kupdate(function: (T) -> T) {
    contract { callsInPlace(function, InvocationKind.AT_LEAST_ONCE) }
    while (true) {
        val prevValue = get()
        if (compareAndSet(prevValue, function(prevValue))) return
    }
}

///**
// * Creates a MutableSharedStrum with an optional replay buffer.
// * @param replay The number of values to replay to new collectors (default: 0)
// */
//fun <T> MutableSharedStrum(replay: Int = 0): MutableSharedStrum<T> = MutableSharedStrumImpl(replay)

/**
 * Creates a MutableStateStrum with an initial value.
 * @param initialValue The initial state value
 */
fun <T> MutableStateStrum(initialValue: T): MutableStateStrum<T> = object: MutableStateStrum<T>, FusableStructuredStream<T> {
    val delegate = StateStrumImpl(initialValue)

    override fun get(): T = delegate.value
    override fun set(value: T) {
        delegate.value = value
    }

    override fun compareAndSet(expect: T, update: T): Boolean = delegate.compareAndSet(expect, update)

    override fun forEach(consumer: ThrowingConsumer<in T>) {
        delegate.forEach(consumer)
    }

    override fun fuseBuffered(capacity: Int, overflowPolicy: ChannelOverflowPolicy): Strum<T> = fuseStateStrum(capacity)
}

internal fun <T> StateStrum<T>.fuseStateStrum(
    capacity: Int,
): Strum<T> =
    // state flow is always conflated so additional conflation does not have any effect
    // assert { capacity != Channel.CONFLATED } // should be desugared by callers
    //    if ((capacity in 0..1 || capacity == Channel.BUFFERED)) this
    //    else TODO() // fuseSharedStrum(capacity)
    TODO()

