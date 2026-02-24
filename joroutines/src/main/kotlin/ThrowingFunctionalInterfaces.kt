import java.util.function.BiConsumer
import java.util.function.BiFunction
import java.util.function.Consumer
import java.util.function.Function
import java.util.function.Supplier

fun interface ThrowingFunction<T, R>: Function<T, R> {
    companion object {
        @JvmStatic
        fun <T, R> applyScoped(block: ThrowingBiFunction<in JoroutineScope, T, R>): ThrowingFunction<T, R> =
            ThrowingFunction { joroutineScope { scope -> block.applyThrowing(scope, it) } }
    }
    override fun apply(t: T): R = applyThrowing(t)

    @Throws(Throwable::class)
    fun applyThrowing(t: T): R
}

fun interface ThrowingBiFunction<T, U, R>: BiFunction<T, U, R> {
    override fun apply(t: T, u: U): R = applyThrowing(t, u)

    @Throws(Throwable::class)
    fun applyThrowing(t: T, u: U): R
}

fun interface ThrowingSupplier<T>: Supplier<T> {
    companion object {
        @JvmStatic
        fun <T> supplyScoped(block: ThrowingFunction<in JoroutineScope, T>): ThrowingSupplier<T> =
            ThrowingSupplier { joroutineScope { scope -> block.applyThrowing(scope) } }
    }

    override fun get(): T = getThrowing()

    @Throws(Throwable::class)
    fun getThrowing(): T
}

fun interface ThrowingConsumer<T>: Consumer<T> {
    companion object {
        @JvmStatic
        fun <T> consumeScoped(block: ThrowingBiConsumer<in JoroutineScope, T>): ThrowingConsumer<T> =
            ThrowingConsumer { it -> joroutineScope { scope -> block.acceptThrowing(scope, it) } }
    }

    override fun accept(p0: T) {
        acceptThrowing(p0)
    }

    @Throws(Throwable::class)
    fun acceptThrowing(t: T)
}

fun interface ThrowingBiConsumer<T, U>: BiConsumer<T, U> {
    override fun accept(t: T, u: U) {
        acceptThrowing(t, u)
    }

    @Throws(Throwable::class)
    fun acceptThrowing(t: T, u: U)
}

fun interface ThrowingRunnable: Runnable {
    companion object {
        @JvmStatic
        fun runScoped(block: ThrowingConsumer<in JoroutineScope>): ThrowingRunnable =
            ThrowingRunnable { joroutineScope { block.acceptThrowing(it) } }
    }

    override fun run() {
        runThrowing()
    }

    @Throws(Throwable::class)
    fun runThrowing()
}