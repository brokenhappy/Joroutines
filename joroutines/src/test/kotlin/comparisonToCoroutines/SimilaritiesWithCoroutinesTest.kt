package comparisonToCoroutines

import joroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class SimilaritiesWithCoroutinesTest {
    @Test
    fun `both scopes wait for children`() {
        val joroutineEvents = mutableListOf<String>()
        joroutineScope {
            launch {
                Thread.sleep(10)
                joroutineEvents.add("child")
            }
            joroutineEvents.add("parent")
        }
        assertEquals(listOf("parent", "child"), joroutineEvents)

        val coroutineEvents = mutableListOf<String>()
        runBlocking {
            coroutineScope {
                launch {
                    kotlinx.coroutines.delay(10)
                    coroutineEvents.add("child")
                }
                coroutineEvents.add("parent")
            }
        }
        assertEquals(listOf("parent", "child"), coroutineEvents)
    }

    @Test
    fun `both async variants return values`() {
        val jResult = joroutineScope { async { 7 }.await() }
        val cResult = runBlocking { async { 7 }.await() }
        assertEquals(jResult, cResult)
    }

    @Test
    fun `child failure fails the scope in both models`() {
        val jFailure = assertFailsWith<Throwable> {
            joroutineScope {
                launch { error("boom") }
            }
        }
        assertTrue(jFailure is IllegalStateException || jFailure.cause is IllegalStateException)

        assertFailsWith<IllegalStateException> {
            runBlocking {
                coroutineScope {
                    launch { error("boom") }
                }
            }
        }
    }
}
