/*
 BIG DISCLAIMER
 I TAKE **NO** CREDIT, ALL THE IMPRESSIVE STUFF IN THIS FILE IS A COPY PASTE FROM kotlinx.coroutines.
 https://github.com/Kotlin/kotlinx.coroutines/blob/master/kotlinx-coroutines-core/common/src/flow/SharedFlow.kt
 I just swapped out suspension points with LockSupport, I just more eagerly try not to block, because it's expensive
 with virtual threads.
 */
package com.woutwerkman.joroutines

import java.util.concurrent.locks.LockSupport
import java.util.function.Consumer
import kotlin.jvm.*


// ------------------------------------ Implementation ------------------------------------

class SharedStrumSlot : AbstractSharedStrumSlot<SharedStrumImpl<*>>() {
    @JvmField
    var index = -1L // current "to-be-emitted" index, -1 means the slot is free now

    @JvmField
    var parkedThread: ThreadBasedContinuation? = null // collector waiting for new value

    override fun allocateLocked(strum: SharedStrumImpl<*>): Boolean {
        if (index >= 0) return false // not free
        index = strum.updateNewCollectorIndexLocked()
        return true
    }

    override fun freeLocked(strum: SharedStrumImpl<*>): Array<ThreadBasedContinuation?> {
//        assert { index >= 0 }
        val oldIndex = index
        index = -1L
        parkedThread = null // cleanup continuation reference
        return strum.updateCollectorIndexLocked(oldIndex)
    }
}

open class SharedStrumImpl<T>(
    private val replay: Int,
    private val bufferCapacity: Int,
    private val onChannelOverflow: ChannelOverflowPolicy
) : AbstractSharedStrum<SharedStrumSlot>() {
    /*
        Logical structure of the buffer

                  buffered values
             /-----------------------\
                          replayCache      queued emitters
                          /----------\/----------------------\
         +---+---+---+---+---+---+---+---+---+---+---+---+---+---+---+---+
         |   | 1 | 2 | 3 | 4 | 5 | 6 | E | E | E | E | E | E |   |   |   |
         +---+---+---+---+---+---+---+---+---+---+---+---+---+---+---+---+
               ^           ^           ^                      ^
               |           |           |                      |
              head         |      head + bufferSize     head + totalSize
               |           |           |
     index of the slowest  |    index of the fastest
      possible collector   |     possible collector
               |           |
               |     replayIndex == new collector's index
               \---------------------- /
          range of possible minCollectorIndex

          head == minOf(minCollectorIndex, replayIndex) // by definition
          totalSize == bufferSize + queueSize // by definition

       INVARIANTS:
          minCollectorIndex = activeSlots.minOf { it.index } ?: (head + bufferSize)
          replayIndex <= head + bufferSize
     */

    // Stored state
    private var buffer: Array<Any?>? = null // allocated when needed, allocated size always power of two
    private var replayIndex = 0L // minimal index from which new collector gets values
    private var minCollectorIndex = 0L // minimal index of active collectors, equal to replayIndex if there are none
    private var bufferSize = 0 // number of buffered values
    private var queueSize = 0 // number of queued emitters

    // Computed state
    private val head: Long get() = minOf(minCollectorIndex, replayIndex)
    private val replaySize: Int get() = (head + bufferSize - replayIndex).toInt()
    private val totalSize: Int get() = bufferSize + queueSize
    private val bufferEndIndex: Long get() = head + bufferSize
    private val queueEndIndex: Long get() = head + bufferSize + queueSize

    @Suppress("UNCHECKED_CAST")
    fun forEach(consumer: Consumer<in T>): Nothing {
        val slot = allocateSlot()
        try {
            while (true) {
                var newValue: Any?
                while (true) {
                    newValue = tryTakeValue(slot) // attempt no-block fast path first
                    if (newValue !== NoValue) break
                    awaitValue(slot) // await signal that the new value is available
                }
                if (Thread.currentThread().isInterrupted) throw InterruptedException()
                consumer.accept(newValue as T)
            }
        } finally {
            freeSlot(slot)
        }
    }

    fun tryEmit(value: T): Boolean {
        var resumes: Array<ThreadBasedContinuation?> = EMPTY_PARKED_THREADS
        val emitted = synchronized(this) {
            if (tryEmitLocked(value)) {
                resumes = findSlotsToResumeLocked(resumes)
                true
            } else {
                false
            }
        }
        for (cont in resumes) cont?.unpark()
        return emitted
    }

    fun emit(value: T) {
        if (tryEmit(value)) return // fast-path
        emitBlocking(value)
    }

    @Suppress("UNCHECKED_CAST")
    private fun tryEmitLocked(value: T): Boolean {
        // Fast path without collectors -> no buffering
        if (nCollectors == 0) {
            tryEmitNoCollectorsLocked(value)
            return true
        }
        // With collectors we'll have to buffer
        // cannot emit now if buffer is full & blocked by slow collectors
        if (bufferSize >= bufferCapacity && minCollectorIndex <= replayIndex) {
            when (onChannelOverflow) {
                ChannelOverflowPolicy.Block -> return false // will block
                ChannelOverflowPolicy.DropLatest -> return true // just drop incoming
                ChannelOverflowPolicy.DropOldest -> {} // force enqueue & drop oldest instead
            }
        }
        enqueueLocked(value)
        bufferSize++ // value was added to buffer
        // drop oldest from the buffer if it became more than bufferCapacity
        if (bufferSize > bufferCapacity) dropOldestLocked()
        // keep replaySize not larger that needed
        if (replaySize > replay) { // increment replayIndex by one
            updateBufferLocked(replayIndex + 1, minCollectorIndex, bufferEndIndex, queueEndIndex)
        }
        return true
    }

    private fun tryEmitNoCollectorsLocked(value: T) {
//        assert { nCollectors == 0 }
        if (replay == 0) return // no need to replay, just forget it now
        enqueueLocked(value) // enqueue to replayCache
        bufferSize++ // value was added to buffer
        // drop oldest from the buffer if it became more than replay
        if (bufferSize > replay) dropOldestLocked()
        minCollectorIndex = head + bufferSize // a default value (max allowed)
    }

    private fun dropOldestLocked() {
        buffer!!.setBufferAt(head, null)
        bufferSize--
        val newHead = head + 1
        if (replayIndex < newHead) replayIndex = newHead
        if (minCollectorIndex < newHead) correctCollectorIndexesOnDropOldest(newHead)
//        assert { head == newHead } // since head = minOf(minCollectorIndex, replayIndex) it should have updated
    }

    private fun correctCollectorIndexesOnDropOldest(newHead: Long) {
        forEachSlotLocked { slot ->
            @Suppress("ConvertTwoComparisonsToRangeCheck") // Bug in JS backend
            if (slot.index >= 0 && slot.index < newHead) {
                slot.index = newHead // force move it up (this collector was too slow and missed the value at its index)
            }
        }
        minCollectorIndex = newHead
    }

    // enqueues item to buffer array, caller shall increment either bufferSize or queueSize
    private fun enqueueLocked(item: Any?) {
        val curSize = totalSize
        val buffer = when (val curBuffer = buffer) {
            null -> growBuffer(null, 0, 2)
            else -> if (curSize >= curBuffer.size) growBuffer(curBuffer, curSize,curBuffer.size * 2) else curBuffer
        }
        buffer.setBufferAt(head + curSize, item)
    }

    private fun growBuffer(curBuffer: Array<Any?>?, curSize: Int, newSize: Int): Array<Any?> {
        check(newSize > 0) { "Buffer size overflow" }
        val newBuffer = arrayOfNulls<Any?>(newSize).also { buffer = it }
        if (curBuffer == null) return newBuffer
        val head = head
        for (i in 0 until curSize) {
            newBuffer.setBufferAt(head + i, curBuffer.getBufferAt(head + i))
        }
        return newBuffer
    }

    private fun emitBlocking(value: T) {
        var parkedThreadsToResume: Array<ThreadBasedContinuation?> = EMPTY_PARKED_THREADS
        val emitter = synchronized(this) lock@{
            // recheck buffer under lock again (make sure it is really full)
            if (tryEmitLocked(value)) {
                parkedThreadsToResume = findSlotsToResumeLocked(parkedThreadsToResume)
                return@lock null
            }
            // add blocked emitter to the buffer
            Emitter(this, head + totalSize, value, initialThreadAndParkingStatus()).also {
                enqueueLocked(it)
                queueSize++ // added to queue of waiting emitters
                // synchronous shared strum might rendezvous with waiting emitter
                if (bufferCapacity == 0) parkedThreadsToResume = findSlotsToResumeLocked(parkedThreadsToResume)
            }
        }
        // outside of the lock: resume slots if needed
        for (t in parkedThreadsToResume) t?.unpark()
        if (emitter == null) return
        emitter.parkedThread.park(onInterrupted = { emitter.dispose() })
    }

    private fun cancelEmitter(emitter: Emitter): Unit = synchronized(this) {
        if (emitter.index < head) return // already skipped past this index
        val buffer = buffer!!
        if (buffer.getBufferAt(emitter.index) !== emitter) return // already resumed
        buffer.setBufferAt(emitter.index, NoValue)
        cleanupTailLocked()
    }

    internal fun updateNewCollectorIndexLocked(): Long {
        val index = replayIndex
        if (index < minCollectorIndex) minCollectorIndex = index
        return index
    }

    // Is called when a collector disappears or changes index, returns a list of continuations to resume after lock
    internal fun updateCollectorIndexLocked(oldIndex: Long): Array<ThreadBasedContinuation?> {
//        assert { oldIndex >= minCollectorIndex }
        if (oldIndex > minCollectorIndex) return EMPTY_PARKED_THREADS // nothing changes, it was not min
        // start computing new minimal index of active collectors
        val head = head
        var newMinCollectorIndex = head + bufferSize
        // take into account a special case of sync shared strum that can go past 1st queued emitter
        if (bufferCapacity == 0 && queueSize > 0) newMinCollectorIndex++
        forEachSlotLocked { slot ->
            @Suppress("ConvertTwoComparisonsToRangeCheck") // Bug in JS backend
            if (slot.index >= 0 && slot.index < newMinCollectorIndex) newMinCollectorIndex = slot.index
        }
//        assert { newMinCollectorIndex >= minCollectorIndex } // can only grow
        if (newMinCollectorIndex <= minCollectorIndex) return EMPTY_PARKED_THREADS // nothing changes
        // Compute new buffer size if we drop items we no longer need and no emitter is resumed:
        // We must keep all the items from newMinIndex to the end of buffer
        var newBufferEndIndex = bufferEndIndex // var to grow when waiters are resumed
        val maxResumeCount = if (nCollectors > 0) {
            // If we have collectors we can resume up to maxResumeCount waiting emitters
            // a) queueSize -> that's how many waiting emitters we have
            // b) bufferCapacity - newBufferSize0 -> that's how many we can afford to resume to add w/o exceeding bufferCapacity
            val newBufferSize0 = (newBufferEndIndex - newMinCollectorIndex).toInt()
            minOf(queueSize, bufferCapacity - newBufferSize0)
        } else {
            // If we don't have collectors anymore we must resume all waiting emitters
            queueSize // that's how many waiting emitters we have (at most)
        }
        var resumes: Array<ThreadBasedContinuation?> = EMPTY_PARKED_THREADS
        val newQueueEndIndex = newBufferEndIndex + queueSize
        if (maxResumeCount > 0) { // collect emitters to resume if we have them
            resumes = arrayOfNulls(maxResumeCount)
            var resumeCount = 0
            val buffer = buffer!!
            for (curEmitterIndex in newBufferEndIndex until newQueueEndIndex) {
                val emitter = buffer.getBufferAt(curEmitterIndex)
                if (emitter !== NoValue) {
                    emitter as Emitter // must have Emitter class
                    resumes[resumeCount++] = emitter.parkedThread
                    buffer.setBufferAt(curEmitterIndex, NoValue) // make as canceled if we moved ahead
                    buffer.setBufferAt(newBufferEndIndex, emitter.value)
                    newBufferEndIndex++
                    if (resumeCount >= maxResumeCount) break // enough resumed, done
                }
            }
        }
        // Compute new buffer size -> how many values we now actually have after resume
        val newBufferSize1 = (newBufferEndIndex - head).toInt()
        // Note: When nCollectors == 0 we resume ALL queued emitters and we might have resumed more than bufferCapacity,
        // and newMinCollectorIndex might pointing the wrong place because of that. The easiest way to fix it is by
        // forcing newMinCollectorIndex = newBufferEndIndex. We do not needed to update newBufferSize1 (which could be
        // too big), because the only use of newBufferSize1 in the below code is in the minOf(replay, newBufferSize1)
        // expression, which coerces values that are too big anyway.
        if (nCollectors == 0) newMinCollectorIndex = newBufferEndIndex
        // Compute new replay size -> limit to replay the number of items we need, take into account that it can only grow
        var newReplayIndex = maxOf(replayIndex, newBufferEndIndex - minOf(replay, newBufferSize1))
        // adjustment for synchronous case with cancelled emitter (NO_VALUE)
        if (bufferCapacity == 0 && newReplayIndex < newQueueEndIndex && buffer!!.getBufferAt(newReplayIndex) == NoValue) {
            newBufferEndIndex++
            newReplayIndex++
        }
        // Update buffer state
        updateBufferLocked(newReplayIndex, newMinCollectorIndex, newBufferEndIndex, newQueueEndIndex)
        // just in case we've moved all buffered emitters and have NO_VALUE's at the tail now
        cleanupTailLocked()
        // We need to waken up blocked collectors if any emitters were resumed here
        if (resumes.isNotEmpty()) resumes = findSlotsToResumeLocked(resumes)
        return resumes
    }

    private fun updateBufferLocked(
        newReplayIndex: Long,
        newMinCollectorIndex: Long,
        newBufferEndIndex: Long,
        newQueueEndIndex: Long
    ) {
        // Compute new head value
        val newHead = minOf(newMinCollectorIndex, newReplayIndex)
//        assert { newHead >= head }
        // cleanup items we don't have to buffer anymore (because head is about to move)
        for (index in head until newHead) buffer!!.setBufferAt(index, null)
        // update all state variables to newly computed values
        replayIndex = newReplayIndex
        minCollectorIndex = newMinCollectorIndex
        bufferSize = (newBufferEndIndex - newHead).toInt()
        queueSize = (newQueueEndIndex - newBufferEndIndex).toInt()
        // check our key invariants (just in case)
//        assert { bufferSize >= 0 }
//        assert { queueSize >= 0 }
//        assert { replayIndex <= this.head + bufferSize }
    }

    // Removes all the NO_VALUE items from the end of the queue and reduces its size
    private fun cleanupTailLocked() {
        // If we have synchronous case, then keep one emitter queued
        if (bufferCapacity == 0 && queueSize <= 1) return // return, don't clear it
        val buffer = buffer!!
        while (queueSize > 0 && buffer.getBufferAt(head + totalSize - 1) === NoValue) {
            queueSize--
            buffer.setBufferAt(head + totalSize, null)
        }
    }

    // returns NO_VALUE if cannot take value without suspension
    private fun tryTakeValue(slot: SharedStrumSlot): Any? {
        var resumes: Array<ThreadBasedContinuation?> = EMPTY_PARKED_THREADS
        val value = synchronized(this) {
            val index = tryPeekLocked(slot)
            if (index < 0) {
                NoValue
            } else {
                val oldIndex = slot.index
                val newValue = getPeekedValueLockedAt(index)
                slot.index = index + 1 // points to the next index after peeked one
                resumes = updateCollectorIndexLocked(oldIndex)
                newValue
            }
        }
        for (resume in resumes) resume?.unpark()
        return value
    }

    // returns -1 if cannot peek value without suspension
    private fun tryPeekLocked(slot: SharedStrumSlot): Long {
        // return buffered value if possible
        val index = slot.index
        if (index < bufferEndIndex) return index
        if (bufferCapacity > 0) return -1L // if there's a buffer, never try to rendezvous with emitters
        // Synchronous shared flow (bufferCapacity == 0) tries to rendezvous
        if (index > head) return -1L // ... but only with the first emitter (never look forward)
        if (queueSize == 0) return -1L // nothing there to rendezvous with
        return index // rendezvous with the first emitter
    }

    private fun getPeekedValueLockedAt(index: Long): Any? =
        when (val item = buffer!!.getBufferAt(index)) {
            is Emitter -> item.value
            else -> item
        }

    private fun awaitValue(slot: SharedStrumSlot) {
        val threadAndParkingStatus = synchronized(this) {
            // recheck under this lock
            if (tryPeekLocked(slot) < 0) {
                initialThreadAndParkingStatus().also { slot.parkedThread = it } // Ok -- blocking
            } else {
                // has value, no need to block
                return
            }
        }

        threadAndParkingStatus.park()
        return
    }

    private fun findSlotsToResumeLocked(resumesIn: Array<ThreadBasedContinuation?>): Array<ThreadBasedContinuation?> {
        var resumes: Array<ThreadBasedContinuation?> = resumesIn
        var resumeCount = resumesIn.size
        forEachSlotLocked loop@{ slot ->
            val threadAndParkingStatus = slot.parkedThread ?: return@loop // only waiting slots
            if (tryPeekLocked(slot) < 0) return@loop // only slots that can peek a value
            if (resumeCount >= resumes.size) resumes = resumes.copyOf(maxOf(2, 2 * resumes.size))
            resumes[resumeCount++] = threadAndParkingStatus
            slot.parkedThread = null // not waiting anymore
        }
        return resumes
    }

    override fun createSlot() = SharedStrumSlot()
    override fun createSlotArray(size: Int): Array<SharedStrumSlot?> = arrayOfNulls(size)

    override fun resetReplayCache() = synchronized(this) {
        // Update buffer state
        updateBufferLocked(
            newReplayIndex = bufferEndIndex,
            newMinCollectorIndex = minCollectorIndex,
            newBufferEndIndex = bufferEndIndex,
            newQueueEndIndex = queueEndIndex
        )
    }

    // TODO
//    override fun fuse(context: CoroutineContext, capacity: Int, onBufferOverstrum: ChannelOverflow) =
//        fuseSharedStrum(context, capacity, onChannelOverflow)

    private class Emitter(
        @JvmField val strum: SharedStrumImpl<*>,
        @JvmField var index: Long,
        @JvmField val value: Any?,
        @JvmField val parkedThread: ThreadBasedContinuation
    ) {
        fun dispose() = strum.cancelEmitter(this)
    }
}


private fun initialThreadAndParkingStatus() = ThreadBasedContinuation(Thread.currentThread(), shouldGetUnparked = false)

/**
 * Unlike kx coroutine continuations, threads might sporadically get unparked.
 * So they need to check whether the reason for unparking still holds.
 */
class ThreadBasedContinuation(
    @JvmField
    @PublishedApi internal val thread: Thread,
    @JvmField
    @Volatile
    @PublishedApi internal var shouldGetUnparked: Boolean = false,
) {
    /** Handles spurious unparks */
    inline fun park(onInterrupted: () -> Unit = { }) {
        while (true) {
            LockSupport.park(thread)
            if (Thread.currentThread().isInterrupted) {
                onInterrupted()
                throw InterruptedException()
            }
            if (shouldGetUnparked) return
        }
    }

    fun unpark() {
        shouldGetUnparked = true
        thread.unpark()
    }
}

@JvmField
internal val NoValue = Symbol("NO_VALUE")

private fun Array<Any?>.getBufferAt(index: Long) = get(index.toInt() and (size - 1))
private fun Array<Any?>.setBufferAt(index: Long, item: Any?) = set(index.toInt() and (size - 1), item)

/**
 * A strategy for buffer overflow handling in [channels][Channel] and [strums][Strum] that
 * controls what is going to be sacrificed on buffer overflow:
 *
 * - [Block] &mdash; the upstream that is [sending][SendChannel.send] or
 *   is passing a value is **blocked** while the buffer is full.
 * - [DropOldest] &mdash; **the oldest** value in the buffer is dropped on overflow, and the new value is added,
 *   all without blocking.
 * - [DropLatest] &mdash; the buffer remains unchanged on overflow, and the value that we were going to add
 *   gets discarded, all without blocking.
 */
enum class ChannelOverflowPolicy {
    /**
     * Block until free space appears in the buffer.
     *
     * Use this to create backpressure, forcing the producers to slow down creation of new values in response to
     * consumers not being able to process the incoming values in time.
     * [Block] is a good choice when all elements must eventually be processed.
     */
    Block,

    /**
     * Drop **the oldest** value in the buffer on overflow, add the new value to the buffer, do not block.
     *
     * Use this in scenarios when only the last few values are important and skipping the processing of severely
     * outdated ones is desirable.
     */
    DropOldest,

    /**
     * Leave the buffer unchanged on overflow, dropping the value that we were going to add, do not block.
     *
     * This option can be used in rare advanced scenarios where all elements that are expected to enter the buffer are
     * equal, so it is not important which of them get thrown away.
     */
    DropLatest,
}