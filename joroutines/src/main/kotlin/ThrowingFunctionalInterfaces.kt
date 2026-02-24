import java.util.function.BiConsumer
import java.util.function.BiFunction
import java.util.function.Consumer
import java.util.function.Function
import java.util.function.Supplier

/**
 * A Throwing version of [Function].
 * Calling [apply] WILL throw EXACTLY the exception that is thrown by [applyThrowing].
 * This means that [apply] can and will throw checked exceptions.
 */
fun interface ThrowingFunction<T, R>: Function<T, R> {
    companion object {
        /**
         * A composable utility function that allows you to shorten:
         * ```
         * x -> {
         *     return joroutineScope { scope ->
         *         ...
         *     }
         * }
         * ```
         * to:
         * ```
         * applyScoped { scope, x -> ... }
         * ```
         */
        @JvmStatic
        fun <T, R> applyScoped(block: ThrowingBiFunction<in JoroutineScope, T, R>): ThrowingFunction<T, R> =
            ThrowingFunction { joroutineScope { scope -> block.applyThrowing(scope, it) } }
    }

    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [applyThrowing], including checked exceptions.
     */
    override fun apply(t: T): R = applyThrowing(t)

    /**
     * Similar to what you are used to from [Function.apply], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [apply].
     */
    @Throws(Throwable::class)
    fun applyThrowing(t: T): R
}

/**
 * A Throwing version of [BiFunction].
 * Calling [apply] WILL throw EXACTLY the exception that is thrown by [applyThrowing].
 * This means that [apply] can and will throw checked exceptions.
 */
fun interface ThrowingBiFunction<T, U, R>: BiFunction<T, U, R> {
    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [applyThrowing], including checked exceptions.
     */
    override fun apply(t: T, u: U): R = applyThrowing(t, u)

    /**
     * Similar to what you are used to from [BiFunction.apply], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [apply].
     */
    @Throws(Throwable::class)
    fun applyThrowing(t: T, u: U): R
}

/**
 * A Throwing version of [Supplier].
 * Calling [get] WILL throw EXACTLY the exception that is thrown by [getThrowing].
 * This means that [get] can and will throw checked exceptions.
 */
fun interface ThrowingSupplier<T>: Supplier<T> {
    companion object {
        /**
         * A composable utility function that allows you to shorten:
         * ```
         * () -> {
         *     return joroutineScope { scope ->
         *         ...
         *     }
         * }
         * ```
         * to:
         * ```
         * supplyScoped { scope -> ... }
         * ```
         */
        @JvmStatic
        fun <T> supplyScoped(block: ThrowingFunction<in JoroutineScope, T>): ThrowingSupplier<T> =
            ThrowingSupplier { joroutineScope { scope -> block.applyThrowing(scope) } }
    }

    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [getThrowing], including checked exceptions.
     */
    override fun get(): T = getThrowing()

    /**
     * Similar to what you are used to from [Supplier.get], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [get].
     */
    @Throws(Throwable::class)
    fun getThrowing(): T
}

/**
 * A Throwing version of [Consumer].
 * Calling [accept] WILL throw EXACTLY the exception that is thrown by [acceptThrowing].
 * This means that [accept] can and will throw checked exceptions.
 */
fun interface ThrowingConsumer<T>: Consumer<T> {
    companion object {
        /**
         * A composable utility function that allows you to shorten:
         * ```
         * x -> {
         *     joroutineScope { scope ->
         *         ...
         *     }
         * }
         * ```
         * to:
         * ```
         * consumeScoped { scope, x -> ... }
         * ```
         */
        @JvmStatic
        fun <T> consumeScoped(block: ThrowingBiConsumer<in JoroutineScope, T>): ThrowingConsumer<T> =
            ThrowingConsumer { it -> joroutineScope { scope -> block.acceptThrowing(scope, it) } }
    }

    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [acceptThrowing], including checked exceptions.
     */
    override fun accept(p0: T) {
        acceptThrowing(p0)
    }

    /**
     * Similar to what you are used to from [Consumer.accept], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [accept].
     */
    @Throws(Throwable::class)
    fun acceptThrowing(t: T)
}

/**
 * A Throwing version of [BiConsumer].
 * Calling [accept] WILL throw EXACTLY the exception that is thrown by [acceptThrowing].
 * This means that [accept] can and will throw checked exceptions.
 */
fun interface ThrowingBiConsumer<T, U>: BiConsumer<T, U> {
    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [acceptThrowing], including checked exceptions.
     */
    override fun accept(t: T, u: U) {
        acceptThrowing(t, u)
    }

    /**
     * Similar to what you are used to from [BiConsumer.accept], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [accept].
     */
    @Throws(Throwable::class)
    fun acceptThrowing(t: T, u: U)
}

/**
 * A Throwing version of [Runnable].
 * Calling [run] WILL throw EXACTLY the exception that is thrown by [runThrowing].
 * This means that [run] can and will throw checked exceptions.
 */
fun interface ThrowingRunnable: Runnable {
    companion object {
        /**
         * A composable utility function that allows you to shorten:
         * ```
         * () -> {
         *     joroutineScope { scope ->
         *         ...
         *     }
         * }
         * ```
         * to:
         * ```
         * runScoped { scope -> ... }
         * ```
         */
        @JvmStatic
        fun runScoped(block: ThrowingConsumer<in JoroutineScope>): ThrowingRunnable =
            ThrowingRunnable { joroutineScope { block.acceptThrowing(it) } }
    }

    /**
     * An unchecked exception
     * Throws EXACTLY the functions thrown by [runThrowing], including checked exceptions.
     */
    override fun run() {
        runThrowing()
    }

    /**
     * Similar to what you are used to from [Runnable.run], but it allows you to throw any exception.
     * If you want to call this function, and uncheck the exceptions, call [run].
     */
    @Throws(Throwable::class)
    fun runThrowing()
}