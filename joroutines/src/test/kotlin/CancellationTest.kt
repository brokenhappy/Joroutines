import com.woutwerkman.withExecutionAlignment
import kotlin.test.Test

class CancellationTest {
    @Test
    fun `cancel cancels running task`() = withExecutionAlignment {
        val task = launch {
            align("task started")
            try {
                awaitInterruption()
            } catch (e: InterruptedException) {
                alignNonInterruptible("task interrupted")
            }
        }

        align("task started")
        task.cancel()
        align("task interrupted")
    }

    @Test
    fun `cancel cancels nested child tasks`() = withExecutionAlignment {
        val task = launch {
            launch {
                align("child started")
                try {
                    awaitInterruption()
                } catch (e: InterruptedException) {
                    alignNonInterruptible("child interrupted", numberOfAlignmentsToWaitFor = 3)
                    throw e
                }
            }
            try {
                awaitInterruption()
            } catch (e: InterruptedException) {
                alignNonInterruptible("child interrupted", numberOfAlignmentsToWaitFor = 3)
                throw e
            }
        }

        align("child started")
        task.cancel()
        align("child interrupted", numberOfAlignmentsToWaitFor = 3)
    }

    @Test
    fun `cancel only affects target task not siblings`() = withExecutionAlignment {
        val task1 = launch {
            align("task1 started")
            try {
                awaitInterruption()
            } catch (e: InterruptedException) {
                // task1 cancelled
            }
        }

        val task2 = launch {
            align("task1 done")
            align("task2 completed")
        }

        align("task1 started")
        task1.cancel()
        task1.join()
        alignNonInterruptible("task1 done")
        align("task2 completed")
    }

    @Test
    fun `join after cancel returns normally`() = withExecutionAlignment {
        val task = launch {
            align("task started")
            try {
                awaitInterruption()
            } catch (e: InterruptedException) {
                alignNonInterruptible("task cancelled")
            }
        }

        align("task started")
        task.cancel()
        align("task cancelled")
        task.join()
    }
}
