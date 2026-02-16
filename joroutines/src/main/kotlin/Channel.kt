
import Channel.Factory.BUFFERED
import Channel.Factory.CONFLATED

interface SendChannel<in E> {
    suspend fun send(element: E)
    fun close(cause: Throwable? = null): Boolean
    fun invokeOnClose(handler: (cause: Throwable?) -> Unit)
}

/**
 * Receiver's interface to a [Channel].
 *
 * Combined, [SendChannel] and [ReceiveChannel] define the complete [Channel] interface.
 */
interface ReceiveChannel<out E> {
    fun receive(): E
    fun cancel()
}

interface Channel<E> : SendChannel<E>, ReceiveChannel<E> {
    /**
     * Constants for the channel factory function `Channel()`.
     */
    companion object Factory {
        /**
         * An unlimited buffer capacity.
         *
         * `Channel(UNLIMITED)` creates a channel with an unlimited buffer, which never suspends the sender.
         * The total amount of elements that can be sent to the channel is limited only by the available memory.
         *
         * If [BufferOverflow] is specified for the channel, it is completely ignored,
         * as the channel never suspends the sender.
         *
         * ```
         * val channel = Channel<Int>(Channel.UNLIMITED)
         * repeat(1000) {
         *    channel.trySend(it)
         * }
         * repeat(1000) {
         *    check(channel.tryReceive().getOrNull() == it)
         * }
         * ```
         */
        const val UNLIMITED: Int = Int.MAX_VALUE

        /**
         * The zero buffer capacity.
         *
         * For the default [BufferOverflow] value of [BufferOverflow.SUSPEND],
         * `Channel(RENDEZVOUS)` creates a channel without a buffer.
         * An element is transferred from the sender to the receiver only when [send] and [receive] invocations meet
         * in time (that is, they _rendezvous_),
         * so [send] suspends until another coroutine invokes [receive],
         * and [receive] suspends until another coroutine invokes [send].
         *
         * ```
         * val channel = Channel<Int>(Channel.RENDEZVOUS)
         * check(channel.trySend(5).isFailure) // sending fails: no receiver is waiting
         * launch(start = CoroutineStart.UNDISPATCHED) {
         *     val element = channel.receive() // suspends
         *     check(element == 3)
         * }
         * check(channel.trySend(3).isSuccess) // sending succeeds: receiver is waiting
         * ```
         *
         * If a different [BufferOverflow] is specified,
         * `Channel(RENDEZVOUS)` creates a channel with a buffer of size 1:
         *
         * ```
         * val channel = Channel<Int>(0, onBufferOverflow = BufferOverflow.DROP_OLDEST)
         * // None of the calls suspend, since the buffer overflow strategy is not SUSPEND
         * channel.send(1)
         * channel.send(2)
         * channel.send(3)
         * check(channel.receive() == 3)
         * ```
         */
        const val RENDEZVOUS: Int = 0

        /**
         * A single-element buffer with conflating behavior.
         *
         * Specifying [CONFLATED] as the capacity in the `Channel(...)` factory function is equivalent to
         * creating a channel with a buffer of size 1 and a [BufferOverflow] strategy of [BufferOverflow.DROP_OLDEST]:
         * `Channel(1, onBufferOverflow = BufferOverflow.DROP_OLDEST)`.
         * Such a channel buffers at most one element and conflates all subsequent `send` and `trySend` invocations
         * so that the receiver always gets the last element sent, **losing** the previously sent elements:
         * see the "Undelivered elements" section in the [Channel] documentation.
         * [Sending][send] to this channel never suspends, and [trySend] always succeeds.
         *
         * ```
         * val channel = Channel<Int>(Channel.CONFLATED)
         * channel.send(1)
         * channel.send(2)
         * channel.send(3)
         * check(channel.receive() == 3)
         * ```
         *
         * Specifying a [BufferOverflow] other than [BufferOverflow.SUSPEND] is not allowed with [CONFLATED], and
         * an [IllegalArgumentException] is thrown if such a combination is used.
         * For creating a conflated channel that instead keeps the existing element in the channel and throws out
         * the new one, use `Channel(1, onBufferOverflow = BufferOverflow.DROP_LATEST)`.
         */
        const val CONFLATED: Int = -1

        /**
         * A channel capacity marker that is substituted by the default buffer capacity.
         *
         * When passed as a parameter to the `Channel(...)` factory function, the default buffer capacity is used.
         * For [BufferOverflow.SUSPEND] (the default buffer overflow strategy), the default capacity is 64,
         * but on the JVM it can be overridden by setting the [DEFAULT_BUFFER_PROPERTY_NAME] system property.
         * The overridden value is used for all channels created with a default buffer capacity,
         * including those created in third-party libraries.
         *
         * ```
         * val channel = Channel<Int>(Channel.BUFFERED)
         * repeat(100) {
         *     channel.trySend(it)
         * }
         * channel.close()
         * // The check can fail if the default buffer capacity is changed
         * check(channel.toList() == (0..<64).toList())
         * ```
         *
         * If a different [BufferOverflow] is specified, `Channel(BUFFERED)` creates a channel with a buffer of size 1:
         *
         * ```
         * val channel = Channel<Int>(Channel.BUFFERED, onBufferOverflow = BufferOverflow.DROP_OLDEST)
         * channel.send(1)
         * channel.send(2)
         * channel.send(3)
         * channel.close()
         * check(channel.toList() == listOf(3))
         * ```
         */
        const val BUFFERED: Int = -2

        // only for internal use, cannot be used with Channel(...)
        internal const val OPTIONAL_CHANNEL = -3

        /**
         * Name of the JVM system property for the default channel capacity (64 by default).
         *
         * See [BUFFERED] for details on how this property is used.
         *
         * Setting this property affects the default channel capacity for channel constructors,
         * channel-backed coroutines and flow operators that imply channel usage,
         * including ones defined in 3rd-party libraries.
         *
         * Usage of this property is highly discouraged and is intended to be used as a last-ditch effort
         * as an immediate measure for hot fixes and duct-taping.
         */
        const val DEFAULT_BUFFER_PROPERTY_NAME: String = "kotlinx.coroutines.channels.defaultBuffer"

//        internal val CHANNEL_DEFAULT_CAPACITY = systemProp(DEFAULT_BUFFER_PROPERTY_NAME,
//            64, 1, UNLIMITED - 1
//        )
    }
}

///**
// * Creates a channel. See the [Channel] interface documentation for details.
// *
// * This function is the most flexible way to create a channel.
// * It allows specifying the channel's capacity, buffer overflow strategy, and an optional function to call
// * to handle undelivered elements.
// *
// * ```
// * val allocatedResources = HashSet<Int>()
// * // An autocloseable resource that must be closed when it is no longer needed
// * class Resource(val id: Int): AutoCloseable {
// *     init {
// *         allocatedResources.add(id)
// *     }
// *     override fun close() {
// *         allocatedResources.remove(id)
// *     }
// * }
// * // A channel with a 15-element buffer that drops the oldest element on buffer overflow
// * // and closes the elements that were not delivered to the consumer
// * val channel = Channel<Resource>(
// *     capacity = 15,
// *     onBufferOverflow = BufferOverflow.DROP_OLDEST,
// *     onUndeliveredElement = { element -> element.close() }
// * )
// * // A sender's view of the channel
// * val sendChannel: SendChannel<Resource> = channel
// * repeat(100) {
// *     sendChannel.send(Resource(it))
// * }
// * sendChannel.close()
// * // A receiver's view of the channel
// * val receiveChannel: ReceiveChannel<Resource> = channel
// * val receivedResources = receiveChannel.toList()
// * // Check that the last 15 sent resources were received
// * check(receivedResources.map { it.id } == (85 until 100).toList())
// * // Close the resources that were successfully received
// * receivedResources.forEach { it.close() }
// * // The dropped resources were closed by the channel itself
// * check(allocatedResources.isEmpty())
// * ```
// *
// * For a full explanation of every parameter and their interaction, see the [Channel] interface documentation.
// *
// * @param capacity either a positive channel capacity or one of the constants defined in [Channel.Factory].
// *   See the "Channel capacity" section in the [Channel] documentation.
// * @param onBufferOverflow configures an action on buffer overflow.
// *   See the "Buffer overflow" section in the [Channel] documentation.
// * @param onUndeliveredElement a function that is called when element was sent but was not delivered to the consumer.
// *   See the "Undelivered elements" section in the [Channel] documentation.
// * @throws IllegalArgumentException when [capacity] < -2
// */
//fun <E> Channel(
//    capacity: Int = RENDEZVOUS,
//    onBufferOverflow: BufferOverflow = BufferOverflow.SUSPEND,
//    onUndeliveredElement: ((E) -> Unit)? = null
//): Channel<E> =
//    when (capacity) {
//        RENDEZVOUS -> {
//            if (onBufferOverflow == BufferOverflow.SUSPEND)
//                BufferedChannel(RENDEZVOUS, onUndeliveredElement) // an efficient implementation of rendezvous channel
//            else
//                ConflatedBufferedChannel(1, onBufferOverflow, onUndeliveredElement) // support buffer overflow with buffered channel
//        }
//        CONFLATED -> {
//            require(onBufferOverflow == BufferOverflow.SUSPEND) {
//                "CONFLATED capacity cannot be used with non-default onBufferOverflow"
//            }
//            ConflatedBufferedChannel(1, BufferOverflow.DROP_OLDEST, onUndeliveredElement)
//        }
//        UNLIMITED -> BufferedChannel(UNLIMITED, onUndeliveredElement) // ignores onBufferOverflow: it has buffer, but it never overflows
//        BUFFERED -> { // uses default capacity with SUSPEND
//            if (onBufferOverflow == BufferOverflow.SUSPEND) BufferedChannel(CHANNEL_DEFAULT_CAPACITY, onUndeliveredElement)
//            else ConflatedBufferedChannel(1, onBufferOverflow, onUndeliveredElement)
//        }
//        else -> {
//            if (onBufferOverflow === BufferOverflow.SUSPEND) BufferedChannel(capacity, onUndeliveredElement)
//            else ConflatedBufferedChannel(capacity, onBufferOverflow, onUndeliveredElement)
//        }
//    }

/**
 * Indicates an attempt to [send][SendChannel.send] to a [closed-for-sending][SendChannel.isClosedForSend] channel
 * that was [closed][SendChannel.close] without a cause.
 *
 * If a cause was provided, that cause is thrown from [send][SendChannel.send] instead of this exception.
 * In particular, if the channel was closed because it was [cancelled][ReceiveChannel.cancel],
 * this exception will never be thrown: either the `cause` of the cancellation is thrown,
 * or a new [CancellationException] gets constructed to be thrown from [SendChannel.send].
 *
 * This exception is a subclass of [IllegalStateException], because the sender should not attempt to send to a closed
 * channel after it itself has [closed][SendChannel.close] it, and indicates an error on the part of the programmer.
 * Usually, this exception can be avoided altogether by restructuring the code.
 */
class ClosedSendChannelException(message: String?) : IllegalStateException(message)

/**
 * Indicates an attempt to [receive][ReceiveChannel.receive] from a
 * [closed-for-receiving][ReceiveChannel.isClosedForReceive] channel
 * that was [closed][SendChannel.close] without a cause.
 *
 * If a clause was provided, that clause is thrown from [receive][ReceiveChannel.receive] instead of this exception.
 * In particular, if the channel was closed because it was [cancelled][ReceiveChannel.cancel],
 * this exception will never be thrown: either the `cause` of the cancellation is thrown,
 * or a new [CancellationException] gets constructed to be thrown from [ReceiveChannel.receive].
 *
 * This exception is a subclass of [NoSuchElementException] to be consistent with plain collections.
 */
class ClosedReceiveChannelException(message: String?) : NoSuchElementException(message)
