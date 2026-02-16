
/**
 * Represents a STRUctured STReaM. A Stream, but it's compatible with structured concurrency.
 */
interface Strum<out T> {
    fun interface StructuredStreamConsumer<in T> {
        fun accept(value: T)
    }

    fun forEach(consumer: StructuredStreamConsumer<T>)

//    /**
//     * Runs [consumer] for each element in the stream similar to [forEach].
//     */
//    fun forEachLatest(consumer: StructuredStreamConsumer<T>) {
//        joroutineScope {
//            var job: StructuredTask? = null
//            forEach {
//                job?.cancel()
//                job?.join()
//                job = launch {
//                    consumer.accept(it)
//                }
//            }
//        }
//    }
}

/**
 * A hot Strum that shares emissions to all collectors.
 * Similar to Kotlin's SharedFlow.
 */
interface SharedStrum<out T> : Strum<T>

/**
 * A hot Strum that can emit values and shares emissions to all collectors.
 * Similar to Kotlin's MutableSharedFlow.
 */
interface MutableSharedStrum<T> : SharedStrum<T> {
    /**
     * Emits a value to all active collectors.
     */
    fun emit(value: T)
}
