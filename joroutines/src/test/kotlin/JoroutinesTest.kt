import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class JoroutinesTest {
    @Test
    fun `joroutineScope waits for launch children`() {
        val events = mutableListOf<String>()
        joroutineScope {
            launch {
                Thread.sleep(20)
                events.add("child")
            }
            events.add("parent")
        }
        assertEquals(listOf("parent", "child"), events)
    }

    @Test
    fun `async returns value`() {
        val result = joroutineScope {
            async { 42 }.await()
        }
        assertEquals(42, result)
    }

    @Test
    fun `async runs concurrently with parent`() {
        val started = CountDownLatch(1)
        val finished = CountDownLatch(1)
        joroutineScope {
            val task = async {
                started.countDown()
                Thread.sleep(30)
                finished.countDown()
                7
            }
            assertTrue(started.await(100, TimeUnit.MILLISECONDS))
            assertEquals(7, task.await())
            assertTrue(finished.await(100, TimeUnit.MILLISECONDS))
        }
    }

    @Test
    fun `structured task join waits for child`() {
        val counter = AtomicInteger(0)
        joroutineScope {
            val task = launch {
                Thread.sleep(10)
                counter.incrementAndGet()
            }
            task.join()
            assertEquals(1, counter.get())
        }
    }

    @Test
    fun `resource passes value and waits for consumer`() {
        val trace = mutableListOf<String>()
        val res = resource {
            try {
                pass("value")
            } finally {
                trace.add("producer-after-consume")
            }
        }

        res.use {
            trace.add("consumer-start")
            trace.add("consumer-end")
        }

        assertEquals(
            listOf("consumer-start", "consumer-end", "producer-after-consume"),
            trace,
        )
    }

    @Test
    fun `resource propagates consumer failure`() {
        val res = resource {
            pass("value")
        }

        assertFailsWith<IllegalStateException> {
            res.use {
                error("boom")
            }
        }
    }

    @Test
    fun `strum forEach delivers all items in order`() {
        val items = mutableListOf<String?>()
        val stream = strum {
            pass("a")
            pass(null)
            pass("b")
        }

        stream.forEach { items.add(it) }

        assertEquals(listOf("a", null, "b"), items)
    }

    @Test
    fun `channel strum forEach delivers all items in order`() {
        val items = mutableListOf<Int>()
        val stream = channelStrum {
            pass(1)
            pass(2)
            pass(3)
        }

        stream.forEach { items.add(it) }

        assertEquals(listOf(1, 2, 3), items)
    }

    @Test
    fun `strum producer failure propagates to consumer`() {
        val stream = strum {
            pass(1)
            error("boom")
        }

        val failure = assertFailsWith<Throwable> {
            stream.forEach { }
        }
        assertTrue(failure is IllegalStateException || failure.cause is IllegalStateException)
    }
}
