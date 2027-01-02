package com.alfonsusenrico.financialtracker.listener.data.sync

import android.content.Context
import android.util.Log
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.network.ApiClient
import com.alfonsusenrico.financialtracker.listener.data.network.IngestionApiService
import com.alfonsusenrico.financialtracker.listener.data.network.model.NotificationResultsRequest
import com.alfonsusenrico.financialtracker.listener.data.network.model.NotificationResultsResponse
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.data.reminder.EveningReminderNotifier
import com.alfonsusenrico.financialtracker.listener.data.reminder.EveningReminderWorker
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext

/**
 * Asks the tracker once about every open question and every row under review, and applies the answers together,
 * so what the owner settled in Tinjau leaves the phone at once. It runs when the app opens, before the evening
 * reminder and every hour, whatever the auto-sync switch says: it sends no capture and only reads results of
 * events the tracker already accepted.
 *
 * A check that fails changes no row; the next one asks again.
 */
class OpenItemCheck(
    private val context: Context,
    private val db: AppDatabase = AppDatabase.getDatabase(context),
    private val results: NotificationResults = NotificationResults(context, db),
    private val service: (pairing: String) -> IngestionApiService = { pairing -> ApiClient(context).createService(pairing) },
    /** Checks one event with its own request, for a tracker that does not know the shared one. */
    private val checkOne: (eventId: String) -> Unit = { event -> SyncScheduler.enqueueCompletion(context, event, 0, refresh = true) },
    private val scheduleCompletion: (eventId: String, delayMillis: Long) -> Unit = { event, delay ->
        SyncScheduler.enqueueCompletion(context, event, delay)
    },
    private val now: () -> Long = System::currentTimeMillis
) {
    enum class Outcome { NOTHING_OPEN, CHECKED, ONE_BY_ONE, FAILED }

    private val dao = db.notificationDao()

    suspend fun run(): Outcome = mutex.withLock { check() }

    private suspend fun check(): Outcome {
        val prefs = AppPreferences(context)
        if (!prefs.isConfigured) return Outcome.NOTHING_OPEN
        val pairing = prefs.pairingContext
        val rows = openItems(pairing)
        if (rows.isEmpty()) return Outcome.NOTHING_OPEN
        val response = try {
            service(pairing).getNotificationResults(NotificationResultsRequest(rows.keys.toList()))
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: Exception) {
            return failed("network_unavailable")
        }
        if (response.code() == 404 || response.code() == 405) {
            rows.keys.forEach(checkOne)
            return Outcome.ONE_BY_ONE
        }
        val body = response.body()
        if (!response.isSuccessful || body?.ok != true || body.results == null) return failed("status_${response.code()}")
        if (prefs.pairingContext != pairing) return failed("pairing_changed")
        // Whoever waits for this check may stop waiting; results that arrived are still applied completely.
        withContext(NonCancellable) { apply(rows, body, pairing) }
        return Outcome.CHECKED
    }

    /** By event id: at most 50 open questions and 50 rows under review, within the request's limit of 100. */
    private suspend fun openItems(pairing: String): Map<String, RawNotificationEntity> =
        (dao.getOpenQuestions(pairing) +
            dao.getRefreshableReviews(pairing, now() - ReviewResultRefresh.WINDOW_MILLIS, ReviewResultRefresh.LIMIT))
            .filter { validUuid(it.backendEventId) }
            .associateBy { it.backendEventId!! }

    private suspend fun apply(rows: Map<String, RawNotificationEntity>, body: NotificationResultsResponse, pairing: String) {
        val answered = body.results.orEmpty().mapNotNull { item -> rows[item.eventId]?.let { row -> row to item } }
        results.consumeTogether(answered, pairing).forEach { stopChecks(it, "invalid_result") }
        body.missing.orEmpty().mapNotNull(rows::get).forEach { stopChecks(it, "event_not_found") }
        results.deliverPendingAlerts(pairing)
        for ((row, _) in answered) {
            val updated = dao.getById(row.id) ?: continue
            if (updated.processingStatus !in setOf("queued", "processing")) continue
            scheduleCompletion(updated.backendEventId ?: continue, (updated.nextCheckAt ?: continue) - now())
        }
        // The reminder posted earlier asks for answers that the web has given since.
        if (EveningReminderWorker.lightQuestionCount(db) == 0) EveningReminderNotifier.cancel(context)
    }

    /** As after a single check: an open question stays and its own checks end; a settled row stays as it is. */
    private suspend fun stopChecks(row: RawNotificationEntity, reason: String) {
        if (QuestionRefresh.open(row)) results.deferFollowUp(row, reason, terminal = true)
        else Log.w(TAG, "Review check skipped: reason=$reason")
    }

    private fun failed(reason: String): Outcome {
        Log.w(TAG, "Open items not checked: reason=$reason")
        return Outcome.FAILED
    }

    companion object {
        private const val TAG = "OpenItemCheck"
        private val mutex = Mutex()
    }
}
