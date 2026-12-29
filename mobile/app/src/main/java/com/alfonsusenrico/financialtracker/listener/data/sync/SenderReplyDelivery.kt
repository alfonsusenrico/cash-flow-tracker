package com.alfonsusenrico.financialtracker.listener.data.sync

import android.content.Context
import android.util.Log
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.network.ApiClient
import com.alfonsusenrico.financialtracker.listener.data.network.model.SenderConfirmRequest
import com.alfonsusenrico.financialtracker.listener.data.network.model.SourcePocketConfirmRequest
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.service.SenderConfirmationNotifier
import com.alfonsusenrico.financialtracker.listener.service.SourcePocketConfirmationNotifier
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelChildren
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.util.concurrent.ConcurrentHashMap

/**
 * Single-flight delivery for persisted `sender_replies` rows (sender, source-pocket, and purpose).
 * Shared by in-process delivery (so HiOS WorkManager deferral or backoff never stalls an answer)
 * and [SenderReplyWorker] (the durable offline fallback).
 */
class SenderReplyDelivery(
    private val context: Context,
    private val db: AppDatabase = AppDatabase.getDatabase(context),
    private val scheduleRetry: (replyId: String, delayMillis: Long, continuation: Boolean) -> Unit = { id, delay, continuation ->
        SyncScheduler.enqueueSenderReply(context, id, delay, continuation = continuation)
    },
    private val scheduleCompletion: (eventId: String, continuation: Boolean, refresh: Boolean) -> Unit = { eventId, continuation, refresh ->
        SyncScheduler.enqueueCompletion(context, eventId, 0, continuation = continuation, refresh = refresh)
    },
    private val pollDirect: () -> Unit = { DirectSync.trigger(context) }
) {
    companion object {
        private const val TAG = "SenderReplyDelivery"
        private val job = SupervisorJob()
        private val scope = CoroutineScope(job + Dispatchers.IO)
        private val locks = ConcurrentHashMap<String, Mutex>()

        private fun lockFor(replyId: String): Mutex = locks.computeIfAbsent(replyId) { Mutex() }

        /** Starts in-process delivery for [replyId] without blocking the caller. */
        fun trigger(context: Context, replyId: String) {
            val app = context.applicationContext
            scope.launch {
                try {
                    SenderReplyDelivery(app).deliver(replyId)
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (error: Exception) {
                    // WorkManager remains the durable fallback; never leak uncaught IO exceptions.
                    Log.w(TAG, "In-process reply delivery deferred: ${error.javaClass.simpleName}")
                }
            }
        }

        internal fun cancelActive() {
            job.cancelChildren()
        }
    }

    suspend fun deliver(replyId: String) {
        lockFor(replyId).withLock {
            val dao = db.senderReplyDao()
            val reply = dao.get(replyId) ?: return@withLock
            if (reply.answerKind == PurposeAnswers.KIND) {
                PurposeAnswers(context, db).deliver(reply.replyId)
                return@withLock
            }
            if (reply.state !in setOf("queued", "waiting_auth")) return@withLock
            val prefs = AppPreferences(context)
            suspend fun stop(state: String, error: String) {
                dao.defer(reply.replyId, state, reply.attempt, 0, error)
                if (db.notificationDao().isDeleted(reply.rowId)) return
                if (reply.answerKind == "source_pocket") {
                    SourcePocketConfirmationNotifier.showState(context, reply.eventId, reply.rowId, sourcePocketReplyMessage(state))
                } else {
                    SenderConfirmationNotifier.showState(context, reply.eventId, reply.rowId, senderReplyMessage(state))
                }
            }
            if (prefs.pairingContext != reply.pairingContext) {
                stop("waiting_pairing", "pairing_changed")
                return@withLock
            }
            if (!prefs.isConfigured) {
                stop("waiting_auth", "auth_rejected")
                return@withLock
            }
            val row = db.notificationDao().getById(reply.rowId) ?: return@withLock
            if (row.backendEventId != reply.eventId || row.pairingContext != reply.pairingContext) {
                stop("stale", "result_mismatch")
                return@withLock
            }
            // Even if a poll has moved this event on, replay the same persisted reply ID to recover a lost acknowledgement.
            suspend fun retry(error: String) {
                val delay = senderRetryDelay(reply.attempt)
                dao.defer(reply.replyId, "queued", reply.attempt + 1, System.currentTimeMillis() + delay, error)
                scheduleRetry(reply.replyId, delay, true)
            }
            try {
                val service = ApiClient(context).createService(reply.pairingContext)
                val response = when (reply.answerKind) {
                    "sender" -> service.confirmSender(reply.eventId, SenderConfirmRequest(reply.questionId, reply.replyId, reply.action, reply.name))
                    "source_pocket" -> {
                        if (!validUuid(reply.accountId) || reply.action != "select" || reply.name != null) {
                            stop("invalid", "invalid_reply")
                            return@withLock
                        }
                        service.confirmSourcePocket(reply.eventId, SourcePocketConfirmRequest(reply.questionId, reply.replyId, reply.accountId!!))
                    }
                    else -> {
                        stop("invalid", "invalid_reply")
                        return@withLock
                    }
                }
                // Pairing may have changed while the request was in flight. Never consume into a different pairing.
                if (prefs.pairingContext != reply.pairingContext) {
                    stop("waiting_pairing", "pairing_changed")
                    return@withLock
                }
                when {
                    response.code() in setOf(401, 403) -> stop("waiting_auth", "auth_rejected")
                    response.code() in setOf(404, 409) -> {
                        if (reply.answerKind == "source_pocket") {
                            db.notificationDao().saveSourcePocketOptions(row.id, reply.pairingContext, reply.eventId, null)
                        }
                        stop("stale", "stale_confirmation")
                        scheduleCompletion(reply.eventId, false, true)
                    }
                    response.code() in setOf(400, 422) -> stop("invalid", if (reply.answerKind == "sender") "invalid_sender_name" else "invalid_source_pocket")
                    response.code() == 429 || response.code() >= 500 -> retry("server_unavailable")
                    !response.isSuccessful -> stop("invalid", "invalid_reply")
                    else -> {
                        val body = response.body()
                        val item = body?.result
                        val results = NotificationResults(context, db)
                        if (body?.ok != true || item?.eventId != reply.eventId || item.payloadHash != row.payloadHash) {
                            retry("invalid_result")
                        } else {
                            // Persist the result first. A crash before clearing the outbox only causes an idempotent replay.
                            val accepted = results.consume(row, item, reply.pairingContext)
                            if (!accepted) {
                                retry("invalid_result")
                            } else {
                                dao.accept(reply.replyId)
                                val saved = db.notificationDao().getById(row.id)
                                if (saved?.processingStatus in setOf("queued", "processing")) {
                                    scheduleCompletion(reply.eventId, true, false)
                                    pollDirect()
                                }
                                results.deliverPendingAlerts(reply.pairingContext)
                            }
                        }
                    }
                }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Exception) {
                if (prefs.pairingContext != reply.pairingContext) {
                    stop("waiting_pairing", "pairing_changed")
                } else {
                    retry("network_unavailable")
                }
            }
        }
    }
}
