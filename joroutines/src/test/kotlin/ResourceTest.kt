import com.woutwerkman.withControlAndSubjectExecutionAlignment
import kotlin.test.Test

class ResourceTest {
    @Test
    fun `resource passes value and waits for consumer`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                val res = resource {
                    try {
                        pass("value")
                    } finally {
                        align("Finished producing resource")
                    }
                }

                align("Before use")
                res.use {
                    align("Using $it")
                }
            },
            control = {
                align("Before use")
                align("Using value")
                align("Finished producing resource")
            },
        )
    }

    @Test
    fun `resource propagates consumer failure`() {
        withControlAndSubjectExecutionAlignment(
            subject = {
                try {
                    resource {
                        align("About to pass resource")
                        pass("value")
                    }.use {
                        error("boom")
                    }
                } catch (e: Throwable) {
                    align("Error: ${e.message}")
                }
            },
            control = {
                align("About to pass resource")
                align("Error: boom")
            },
        )
    }
}

fun <T, R> Resource<T>.use(block: JoroutineScope.(T) -> R): R = use { scope, resource -> block(scope, resource) }
