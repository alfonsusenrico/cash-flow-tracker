package com.alfonsusenrico.financialtracker.listener.service

import java.util.concurrent.atomic.AtomicBoolean

/**
 * Tracks whether [com.alfonsusenrico.financialtracker.listener.MainActivity] is actively resumed
 * in the foreground so companion notifications post silently instead of chiming over an open UI.
 */
object ForegroundState {
    private val foreground = AtomicBoolean(false)

    fun setForeground(active: Boolean) {
        foreground.set(active)
    }

    fun isForeground(): Boolean = foreground.get()
}
