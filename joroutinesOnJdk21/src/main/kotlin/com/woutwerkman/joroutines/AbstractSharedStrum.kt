/*
 BIG DISCLAIMER
 I TAKE **NO** CREDIT, ALL THE IMPRESSIVE STUFF IN THIS FILE IS A COPY PASTE FROM kotlinx.coroutines.
 https://github.com/Kotlin/kotlinx.coroutines/blob/master/kotlinx-coroutines-core/common/src/flow/internal/AbstractSharedFlow.kt
 I just swapped out suspension points with LockSupport, I just more eagerly try not to block, because it's expensive
 with virtual threads.
 */
package com.woutwerkman.joroutines

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport

@JvmField
internal val EMPTY_PARKED_THREADS = arrayOfNulls<ThreadBasedContinuation?>(0)

abstract class AbstractSharedStrumSlot<F> {
    abstract fun allocateLocked(strum: F): Boolean
    abstract fun freeLocked(strum: F): Array<ThreadBasedContinuation?> // returns continuations to resume after lock
}

abstract class AbstractSharedStrum<S : AbstractSharedStrumSlot<*>> {
    protected var slots: Array<S?>? = null // allocated when needed
        private set
    protected var nCollectors = 0 // number of allocated (!free) slots
        private set
    private var nextIndex = 0 // oracle for the next free slot index

    protected abstract fun createSlot(): S

    protected abstract fun createSlotArray(size: Int): Array<S?>

    abstract fun resetReplayCache()

    @Suppress("UNCHECKED_CAST")
    protected fun allocateSlot(): S {
        // Actually create slot under lock
        val slot = synchronized(this) {
            val slots = when (val curSlots = slots) {
                null -> createSlotArray(2).also { slots = it }
                else -> if (nCollectors >= curSlots.size) {
                    curSlots.copyOf(2 * curSlots.size).also { slots = it }
                } else {
                    curSlots
                }
            }
            var index = nextIndex
            var slot: S
            while (true) {
                slot = slots[index] ?: createSlot().also { slots[index] = it }
                index++
                if (index >= slots.size) index = 0
                if ((slot as AbstractSharedStrumSlot<Any>).allocateLocked(this)) break // break when found and allocated free slot
            }
            nextIndex = index
            nCollectors++
            slot
        }
        return slot
    }

    @Suppress("UNCHECKED_CAST")
    protected fun freeSlot(slot: S) {
        // Release slot under lock
        val resumes = synchronized(this) {
            nCollectors--
            // Reset next index oracle if we have no more active collectors for more predictable behavior next time
            if (nCollectors == 0) nextIndex = 0
            (slot as AbstractSharedStrumSlot<Any>).freeLocked(this)
        }
        /*
         * Resume parked threads.
         * This can happen when the subscriber that was freed was a slow one and was holding up buffer.
         * When this subscriber was freed, previously queued emitted can now wake up and are resumed here.
         */
        for (cont in resumes) cont?.unpark()
    }

    protected inline fun forEachSlotLocked(block: (S) -> Unit) {
        if (nCollectors == 0) return
        slots?.forEach { slot ->
            if (slot != null) block(slot)
        }
    }
}

fun Thread.unpark() {
    LockSupport.unpark(this)
}

internal inline fun <T> AtomicReference<T>.loop(action: AtomicReference<T>.(value: T) -> Unit) {
    while (true) {
        action(get())
    }
}