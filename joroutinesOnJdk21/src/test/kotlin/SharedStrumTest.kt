//import com.woutwerkman.withExecutionAlignment
//import org.jetbrains.lincheck.Lincheck
//import java.util.concurrent.atomic.AtomicBoolean
//import java.util.concurrent.atomic.AtomicInteger
//import kotlin.test.Test
//import kotlin.test.assertEquals
//import kotlin.test.assertTrue
//
//class SharedStrumTest {
//    @Test
//    fun `MutableSharedStrum emits to single collector`() {
//        withControlAndSubjectExecutionAlignment(
//            subject = {
//                val sharedStrum = MutableSharedStrum<Int>()
//
//                joroutineScope {
//                    launch {
//                        var count = 0
//                        sharedStrum.forEach { value ->
//                            align("Received $value")
//                            count++
//                            if (count == 3) throw InterruptedException()
//                        }
//                    }
//
//                    launch {
//                        align("Received 1")
//                        sharedStrum.emit(1)
//                        align("Received 2")
//                        sharedStrum.emit(2)
//                        align("Received 3")
//                        sharedStrum.emit(3)
//                    }
//                }
//            },
//            control = {
//                align("Received 1")
//                align("Received 2")
//                align("Received 3")
//            },
//        )
//    }
//
//    @Test
//    fun `MutableSharedStrum emits to multiple collectors`() = withExecutionAlignment {
//        val sharedStrum = MutableSharedStrum<Int>()
//
//        joroutineScope {
//            launch {
//                var count = 0
//                sharedStrum.forEach { value ->
//                    align("Collector1: $value")
//                    count++
//                    if (count == 2) throw InterruptedException()
//                }
//            }
//
//            launch {
//                var count = 0
//                sharedStrum.forEach { value ->
//                    align("Collector2: $value")
//                    count++
//                    if (count == 2) throw InterruptedException()
//                }
//            }
//
//            launch {
//                align("Collector1: 1", numberOfAlignmentsToWaitFor = 2)
//                align("Collector2: 1", numberOfAlignmentsToWaitFor = 2)
//                sharedStrum.emit(1)
//                align("Collector1: 2", numberOfAlignmentsToWaitFor = 2)
//                align("Collector2: 2", numberOfAlignmentsToWaitFor = 2)
//                sharedStrum.emit(2)
//            }
//        }
//    }
//
//    @Test
//    fun `MutableSharedStrum with replay buffer replays to new collectors`() {
//        withControlAndSubjectExecutionAlignment(
//            subject = {
//                val sharedStrum = MutableSharedStrum<Int>(replay = 2)
//
//                sharedStrum.emit(1)
//                sharedStrum.emit(2)
//                sharedStrum.emit(3)
//
//                align("Before collecting")
//
//                joroutineScope {
//                    launch {
//                        var count = 0
//                        sharedStrum.forEach { value ->
//                            align("Received $value")
//                            count++
//                            if (count == 3) throw InterruptedException()
//                        }
//                    }
//
//                    launch {
//                        align("Received 2")
//                        align("Received 3")
//                        align("Received 4")
//                        sharedStrum.emit(4)
//                    }
//                }
//            },
//            control = {
//                align("Before collecting")
//                align("Received 2")
//                align("Received 3")
//                align("Received 4")
//            },
//        )
//    }
//
//    @Test
//    fun `MutableSharedStrum with replay buffer keeps only last N values`() {
//        withControlAndSubjectExecutionAlignment(
//            subject = {
//                val sharedStrum = MutableSharedStrum<Int>(replay = 2)
//
//                sharedStrum.emit(1)
//                sharedStrum.emit(2)
//                sharedStrum.emit(3)
//                sharedStrum.emit(4)
//                sharedStrum.emit(5)
//
//                align("Before collecting")
//
//                joroutineScope {
//                    launch {
//                        var count = 0
//                        sharedStrum.forEach { value ->
//                            align("Received $value")
//                            count++
//                            if (count == 2) throw InterruptedException()
//                        }
//                    }
//                }
//            },
//            control = {
//                align("Before collecting")
//                align("Received 4")
//                align("Received 5")
//            },
//        )
//    }
//
//    @Test
//    fun `MutableSharedStrum handles null values`() {
//        withControlAndSubjectExecutionAlignment(
//            subject = {
//                val sharedStrum = MutableSharedStrum<Int?>()
//
//                joroutineScope {
//                    launch {
//                        var count = 0
//                        sharedStrum.forEach { value ->
//                            align("Received $value")
//                            count++
//                            if (count == 3) throw InterruptedException()
//                        }
//                    }
//
//                    launch {
//                        align("Received 1")
//                        sharedStrum.emit(1)
//                        align("Received null")
//                        sharedStrum.emit(null)
//                        align("Received 3")
//                        sharedStrum.emit(3)
//                    }
//                }
//            },
//            control = {
//                align("Received 1")
//                align("Received null")
//                align("Received 3")
//            },
//        )
//    }
//
//    @Test
//    fun `MutableSharedStrum collector can be cancelled`() = withExecutionAlignment {
//        val sharedStrum = MutableSharedStrum<Int>()
//        val cancelled = AtomicBoolean(false)
//
//        joroutineScope {
//            val task = launch {
//                align("Collector started")
//                try {
//                    sharedStrum.forEach { value ->
//                        align("Received $value")
//                    }
//                } catch (e: InterruptedException) {
//                    cancelled.set(true)
//                }
//            }
//
//            launch {
//                align("Collector started")
//                sharedStrum.emit(1)
//                align("Received 1")
//                task.cancel()
//                task.join()
//            }
//        }
//
//        assertTrue(cancelled.get())
//    }
//
//    @Test
//    fun `MutableSharedStrum is thread-safe with concurrent emitters`(): Unit = Lincheck.runConcurrentTest {
//        withExecutionAlignment {
//            val sharedStrum = MutableSharedStrum<Int>()
//            val count = AtomicInteger(0)
//
//            joroutineScope {
//                launch {
//                    sharedStrum.forEach {
//                        if (count.incrementAndGet() == 6) throw InterruptedException()
//                    }
//                }
//
//                launch {
//                    align("both emitters started")
//                    sharedStrum.emit(1)
//                    sharedStrum.emit(2)
//                    sharedStrum.emit(3)
//                }
//
//                launch {
//                    align("both emitters started")
//                    sharedStrum.emit(4)
//                    sharedStrum.emit(5)
//                    sharedStrum.emit(6)
//                }
//            }
//
//            assertEquals(6, count.get())
//        }
//    }
//
//    @Test
//    fun `MutableSharedStrum late collectors miss earlier emissions`() = withExecutionAlignment {
//        val sharedStrum = MutableSharedStrum<Int>()
//        val collector1Count = AtomicInteger(0)
//        val collector2Count = AtomicInteger(0)
//
//        joroutineScope {
//            launch {
//                sharedStrum.forEach {
//                    align("Collector1: $it")
//                    if (collector1Count.incrementAndGet() == 3) throw InterruptedException()
//                }
//            }
//
//            launch {
//                align("Collector1: 1")
//                sharedStrum.emit(1)
//                align("Collector1: 2")
//                sharedStrum.emit(2)
//            }
//
//            launch {
//                align("Collector1: 2")
//                align("Collector1: 3")
//                sharedStrum.forEach {
//                    align("Collector2: $it")
//                    if (collector2Count.incrementAndGet() == 1) throw InterruptedException()
//                }
//            }
//
//            launch {
//                align("Collector2: 3")
//                sharedStrum.emit(3)
//            }
//        }
//
//        assertEquals(3, collector1Count.get())
//        assertEquals(1, collector2Count.get())
//    }
//
//    @Test
//    fun `MutableSharedStrum with replay zero does not replay`() {
//        withControlAndSubjectExecutionAlignment(
//            subject = {
//                val sharedStrum = MutableSharedStrum<Int>(replay = 0)
//
//                sharedStrum.emit(1)
//                sharedStrum.emit(2)
//
//                align("Before collecting")
//
//                joroutineScope {
//                    launch {
//                        var count = 0
//                        sharedStrum.forEach { value ->
//                            align("Received $value")
//                            count++
//                            if (count == 1) throw InterruptedException()
//                        }
//                    }
//
//                    launch {
//                        align("Received 3")
//                        sharedStrum.emit(3)
//                    }
//                }
//            },
//            control = {
//                align("Before collecting")
//                align("Received 3")
//            },
//        )
//    }
//
//    @Test
//    fun `MutableSharedStrum multiple collectors receive concurrent emissions`(): Unit = Lincheck.runConcurrentTest {
//        withExecutionAlignment {
//            val sharedStrum = MutableSharedStrum<Int>()
//            val collector1Count = AtomicInteger(0)
//            val collector2Count = AtomicInteger(0)
//            val collector3Count = AtomicInteger(0)
//
//            joroutineScope {
//                launch {
//                    sharedStrum.forEach {
//                        if (collector1Count.incrementAndGet() == 5) throw InterruptedException()
//                    }
//                }
//
//                launch {
//                    sharedStrum.forEach {
//                        if (collector2Count.incrementAndGet() == 5) throw InterruptedException()
//                    }
//                }
//
//                launch {
//                    sharedStrum.forEach {
//                        if (collector3Count.incrementAndGet() == 5) throw InterruptedException()
//                    }
//                }
//
//                launch {
//                    align("all collectors started", numberOfAlignmentsToWaitFor = 3)
//                    for (i in 1..5) {
//                        sharedStrum.emit(i)
//                    }
//                }
//
//                align("all collectors started", numberOfAlignmentsToWaitFor = 3)
//                align("all collectors started", numberOfAlignmentsToWaitFor = 3)
//                align("all collectors started", numberOfAlignmentsToWaitFor = 3)
//            }
//
//            assertEquals(5, collector1Count.get())
//            assertEquals(5, collector2Count.get())
//            assertEquals(5, collector3Count.get())
//        }
//    }
//}