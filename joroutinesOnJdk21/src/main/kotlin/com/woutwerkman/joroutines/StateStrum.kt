/*
 BIG DISCLAIMER
 I TAKE **NO** CREDIT, ALL THE IMPRESSIVE STUFF IN THIS FILE IS A COPY PASTE FROM kotlinx.coroutines.
 https://github.com/Kotlin/kotlinx.coroutines/blob/master/kotlinx-coroutines-core/common/src/flow/StateFlow.kt
 I just swapped out suspension points with LockSupport, I just more eagerly try not to block, because it's expensive
 with virtual threads.
 */
package com.woutwerkman.joroutines

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import java.util.function.Consumer

class Symbol(private val name: String) {
    override fun toString(): String = name

    @Suppress("UNCHECKED_CAST", "NOTHING_TO_INLINE")
    inline fun <T> unbox(value: Any?): T = if (value === this) null as T else value as T
}

private val None = Symbol("NONE")
private val Pending = Symbol("PENDING")
val Null = Symbol("NONE")

// StateStrum slots are allocated for its collectors
class StateStrumSlot : AbstractSharedStrumSlot<StateStrumImpl<*>>() {
    private val _state = AtomicReference<Any?>(null)

    override fun allocateLocked(strum: StateStrumImpl<*>): Boolean {
        // No need for atomic check & update here, since allocated happens under StateStrum lock
        if (_state.get() != null) return false // not free
        _state.set(None) // allocated
        return true
    }

    override fun freeLocked(strum: StateStrumImpl<*>): Array<ThreadBasedContinuation?> {
        _state.set(null) // free now
        return EMPTY_PARKED_THREADS // nothing more to do
    }

    @Suppress("UNCHECKED_CAST")
    fun makePending() {
        _state.loop { state ->
            when {
                state == null -> return // this slot is free - skip it
                state === Pending -> return // already pending, nothing to do
                state === None -> { // mark as pending
                    if (_state.compareAndSet(state, Pending)) return
                }
                else -> { // must be a blocked state
                    // we must still use CAS here since continuation may get cancelled and free the slot at any time
                    if (_state.compareAndSet(state, None)) {
                        LockSupport.unpark(state as Thread)
                        return
                    }
                }
            }
        }
    }

    fun takePending(): Boolean = _state.getAndSet(None)!!.let { state ->
        // assert { state !is CancellableContinuationImpl<*> }
        return state === Pending
    }


    fun awaitPending() {
        val currentThread = Thread.currentThread()
        if (_state.compareAndSet(None, currentThread)) {
            do {
                LockSupport.park()
                if (Thread.currentThread().isInterrupted) throw InterruptedException()
            } while (_state.get() === currentThread) // Handle Spurious Wakeups
        }
    }
}

class StateStrumImpl<T>(initialState: T) : AbstractSharedStrum<StateStrumSlot>() {
    private val _state = AtomicReference(initialState ?: Null) // T | Null
    private var sequence = 0 // serializes updates, value update is in process when sequence is odd

    var value: T
        get() = Null.unbox(_state.get())
        set(value) {
            updateState(null, value ?: Null)
        }

    fun compareAndSet(expect: T, update: T): Boolean =
        updateState(expect ?: Null, update ?: Null)

    private fun updateState(expectedState: Any?, newState: Any): Boolean {
        var curSequence: Int
        var curSlots: Array<StateStrumSlot?>? // benign race, we will not use it
        synchronized(this) {
            val oldState = _state.get()
            if (expectedState != null && oldState != expectedState) return false // CAS support
            if (oldState == newState) return true // Don't do anything if value is not changing, but CAS -> true
            _state.set(newState)
            curSequence = sequence
            if (curSequence and 1 == 0) { // even sequence means quiescent state strum (no ongoing update)
                curSequence++ // make it odd
                sequence = curSequence
            } else {
                // update is already in process, notify it, and return
                sequence = curSequence + 2 // change sequence to notify, keep it odd
                return true // updated
            }
            curSlots = slots // read current reference to collectors under lock
        }
        /*
           Fire value updates outside of the lock to avoid deadlocks with unconfined coroutines.
           Loop until we're done firing all the changes. This is a sort of simple flat combining that
           ensures sequential firing of concurrent updates and avoids the storm of collector resumes
           when updates happen concurrently from many threads.
         */
        while (true) {
            // Benign race on element read from array
            curSlots?.forEach {
                it?.makePending()
            }
            // check if the value was updated again while we were updating the old one
            synchronized(this) {
                if (sequence == curSequence) { // nothing changed, we are done
                    sequence = curSequence + 1 // make sequence even again
                    return true // done, updated
                }
                // reread everything for the next loop under the lock
                curSequence = sequence
                curSlots = slots
            }
        }
    }

    fun forEach(consumer: Consumer<in T>): Nothing {
        val slot = allocateSlot()
        try {
            var oldState: Any? = null // previously emitted T!! | Null (null -- nothing emitted yet)
            // The loop is arranged so that it starts delivering current value without waiting first
            while (true) {
                // Here the coroutine could have waited for a while to be dispatched,
                // so we use the most recent state here to ensure the best possible conflation of stale values
                val newState = _state.get()
                // always check for cancellation
                if (Thread.currentThread().isInterrupted) throw InterruptedException()
                // Conflate value emissions using equality
                if (oldState == null || oldState != newState) {
                    consumer.accept(Null.unbox(newState))
                    oldState = newState
                }
                // Note: if awaitPending is cancelled, then it bails out of this loop and calls freeSlot
                if (!slot.takePending()) { // try fast-path without blocking first
                    slot.awaitPending() // only block for new values when needed
                }
            }
        } finally {
            freeSlot(slot)
        }
    }

    override fun createSlot() = StateStrumSlot()
    override fun createSlotArray(size: Int): Array<StateStrumSlot?> = arrayOfNulls(size)

    override fun resetReplayCache() {
        throw UnsupportedOperationException("MutableStateFlow.resetReplayCache is not supported")
    }
}