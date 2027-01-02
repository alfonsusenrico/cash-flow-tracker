package com.alfonsusenrico.financialtracker.listener.data.sync

import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import java.util.concurrent.TimeUnit

/**
 * A question's own result checks while it is open: a recorded row's "Apa ini?" question, or a
 * `needs_confirmation` row's account, sender or source-pocket question. The backend also
 * closes these without the phone (web review, ledger edit, bulk review, an accepted history suggestion,
 * movement pairing, a server-side confirmation), and only a fresh result tells the phone. These few checks catch
 * an answer given soon after the payment; after them [OpenItemCheck] asks for all open items together.
 */
object QuestionRefresh {
    /** Delay before the next check, by the number of earlier checks that found the question open. */
    val DELAYS_MILLIS = listOf(
        TimeUnit.MINUTES.toMillis(2),
        TimeUnit.MINUTES.toMillis(10),
        TimeUnit.MINUTES.toMillis(30)
    )

    /** No check of its own is scheduled later than this after capture. */
    val WINDOW_MILLIS = TimeUnit.DAYS.toMillis(7)

    /** Null once the question's own checks are used up or the capture is too old. */
    fun nextCheckAt(capturedAt: Long, step: Int, now: Long): Long? =
        DELAYS_MILLIS.getOrNull(step)?.let { now + it }?.takeIf { it <= capturedAt + WINDOW_MILLIS }

    fun open(row: RawNotificationEntity): Boolean =
        row.processingStatus == "recorded" && row.purposeQuestionId != null || row.processingStatus == "needs_confirmation"
}
