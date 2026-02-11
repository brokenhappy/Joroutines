package comparisonToCoroutines

import joroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class DifferencesWithCoroutinesTest {
    @Test
    fun `joroutines launch on virtual threads by default`() {
        val isVirtual = AtomicBoolean(false)
        joroutineScope {
            val task = launch {
                isVirtual.set(Thread.currentThread().isVirtual)
            }
            task.join()
        }
        assertTrue(isVirtual.get())
    }

    @Test
    fun `coroutines Dispatchers Default uses platform threads`() {
        val isVirtual = AtomicBoolean(true)
        runBlocking {
            val job = launch(Dispatchers.Default) {
                isVirtual.set(Thread.currentThread().isVirtual)
            }
            job.join()
        }
        assertFalse(isVirtual.get())
    }
}
