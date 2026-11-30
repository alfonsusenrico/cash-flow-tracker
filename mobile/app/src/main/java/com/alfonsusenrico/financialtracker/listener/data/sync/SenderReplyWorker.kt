package com.alfonsusenrico.financialtracker.listener.data.sync

import android.content.Context
import androidx.work.CoroutineWorker
import androidx.work.WorkerParameters
import kotlin.math.min

internal fun senderRetryDelay(attempt: Int): Long = min(3_600_000L, 30_000L * (1L shl attempt.coerceIn(0, 7)))

// Keep this class identity so persisted WorkManager jobs survive the typed-outbox upgrade.
class SenderReplyWorker(context: Context, params: WorkerParameters) : CoroutineWorker(context, params) {
    companion object {
        const val REPLY_ID = "reply_id"
    }

    override suspend fun doWork(): Result {
        val replyId = inputData.getString(REPLY_ID) ?: return Result.success()
        SenderReplyDelivery(applicationContext).deliver(replyId)
        return Result.success()
    }
}
