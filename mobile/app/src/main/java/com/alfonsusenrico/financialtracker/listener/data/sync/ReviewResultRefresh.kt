package com.alfonsusenrico.financialtracker.listener.data.sync

import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import java.util.concurrent.TimeUnit

/**
 * Which settled rows [OpenItemCheck] reads again: `needs_review` and `failed` results, and records the tracker
 * flagged for review without a question. The backend can settle such an event later (Tinjau, noise reclassified at
 * startup, later processing), and the phone, which stores these statuses as final, would otherwise keep
 * showing it for review.
 */
object ReviewResultRefresh {
    /** Only rows captured this recently are re-read; older ones still refresh with "Sinkronkan sekarang". */
    val WINDOW_MILLIS = TimeUnit.DAYS.toMillis(30)
    const val LIMIT = 50

    val STATUSES = setOf("needs_review", "failed")

    /** A failed re-read leaves these rows as they are: the phone already shows their last known outcome. */
    fun covers(row: RawNotificationEntity): Boolean = row.processingStatus in STATUSES || row.processingStatus == "recorded"
}
