import java.util.function.Consumer
import java.util.function.Function

fun interface ThrowingFunction<T, R>: Function<T, R> {
    override fun apply(t: T): R = applyThrowing(t)

    @Throws(Throwable::class)
    fun applyThrowing(t: T): R
}

fun interface ThrowingConsumer<T>: Consumer<T> {
    override fun accept(p0: T) {
        acceptThrowing(p0)
    }

    @Throws(Throwable::class)
    fun acceptThrowing(t: T)
}