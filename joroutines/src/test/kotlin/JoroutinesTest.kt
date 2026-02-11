import com.woutwerkman.withExecutionAlignment
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class JoroutinesTest {
    @Test
    fun `joroutineScope waits for launch children`() {
        val events = mutableListOf<String>()
        joroutineScope {
            launch {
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
    fun `async runs concurrently with parent`() = withExecutionAlignment {
        joroutineScope {
            val task = async {
                align("async started")
                align("async finish")
                7
            }
            align("async started")
            align("async finish")
            assertEquals(7, task.await())
        }
    }

    @Test
    fun `structured task join waits for child`() {
        var counter = 0
        joroutineScope {
            val task = launch {
                counter++
            }
            task.join()
            assertEquals(1, counter)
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
        assert(failure is IllegalStateException || failure.cause is IllegalStateException)
    }
}
