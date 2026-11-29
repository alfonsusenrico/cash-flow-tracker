package com.alfonsusenrico.financialtracker.listener

import android.app.Application
import android.content.Context
import android.util.Log
import androidx.compose.ui.test.assertIsDisplayed
import androidx.compose.ui.test.junit4.createComposeRule
import androidx.compose.ui.test.onNodeWithText
import androidx.compose.ui.test.performClick
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.work.Configuration
import androidx.work.WorkInfo
import androidx.work.WorkManager
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.WorkManagerTestInitHelper
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.model.SenderReplyEntity
import com.alfonsusenrico.financialtracker.listener.data.network.model.AccountChoice
import com.alfonsusenrico.financialtracker.listener.data.network.model.ConfirmationQuestion
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationResults
import com.alfonsusenrico.financialtracker.listener.data.sync.SenderReplies
import com.alfonsusenrico.financialtracker.listener.data.sync.SenderReplyDelivery
import com.alfonsusenrico.financialtracker.listener.data.sync.SyncScheduler
import com.alfonsusenrico.financialtracker.listener.ui.questions.SenderQuestionControls
import com.alfonsusenrico.financialtracker.listener.ui.shell.CompanionViewModel
import com.alfonsusenrico.financialtracker.listener.ui.theme.CompanionTheme
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.annotation.Config
import java.util.UUID

/**
 * Verifies that owner-initiated sends preempt sleeping WorkManager backoff across all three outboxes,
 * that sender replies (including "Catat tanpa nama") deliver directly in-process with single-flight locking,
 * and that queued replies expose a "Kirim sekarang" action in the UI.
 */
@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class ManualSyncPreemptionTest {

    @get:Rule val compose = createComposeRule()

    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val prefs = AppPreferences(context)
    private lateinit var workManager: WorkManager
    private lateinit var db: AppDatabase
    private lateinit var server: MockWebServer
    private lateinit var pairing: String

    @Before fun setUp() = runBlocking {
        WorkManagerTestInitHelper.initializeTestWorkManager(
            context,
            Configuration.Builder().setMinimumLoggingLevel(Log.DEBUG).setExecutor(SynchronousExecutor()).build()
        )
        workManager = WorkManager.getInstance(context)
        server = MockWebServer()
        server.start()
        TestEndpoint.set(context, server.url("/").toString().trimEnd('/'))
        prefs.apiKey = "fictional-manual-sync-key"
        pairing = prefs.pairingContext
        db = AppDatabase.getDatabase(context)
        withContext(Dispatchers.IO) { db.clearAllTables() }
    }

    @After fun tearDown() = runBlocking {
        workManager.cancelAllWork().result.get()
        withContext(Dispatchers.IO) { db.clearAllTables() }
        server.shutdown()
        prefs.apiKey = ""
    }

    private fun activeId(name: String): UUID =
        workManager.getWorkInfosForUniqueWork(name).get().single { !it.state.isFinished }.id

    @Test fun replacePreemptsExistingWorkWhileKeepPreservesIt() {
        SyncScheduler.enqueueImmediateSync(context)
        val firstNotif = activeId(SyncScheduler.IMMEDIATE_SYNC_WORK)
        SyncScheduler.enqueueImmediateSync(context, replace = false)
        assertEquals(firstNotif, activeId(SyncScheduler.IMMEDIATE_SYNC_WORK))
        SyncScheduler.enqueueImmediateSync(context, replace = true)
        val replacedNotif = activeId(SyncScheduler.IMMEDIATE_SYNC_WORK)
        assertNotEquals(firstNotif, replacedNotif)

        SyncScheduler.enqueueTextCaptures(context)
        val firstText = activeId(SyncScheduler.TEXT_CAPTURE_WORK)
        SyncScheduler.enqueueTextCaptures(context, replace = true)
        assertNotEquals(firstText, activeId(SyncScheduler.TEXT_CAPTURE_WORK))

        val replyId = "00000000-0000-4000-8000-000000009001"
        val workName = "sender_reply_$replyId"
        SyncScheduler.enqueueSenderReply(context, replyId, delayMillis = 3_600_000L)
        val delayedReply = activeId(workName)
        SyncScheduler.enqueueSenderReply(context, replyId, delayMillis = 0L, replace = false)
        assertEquals(delayedReply, activeId(workName))
        SyncScheduler.enqueueSenderReply(context, replyId, delayMillis = 0L, replace = true)
        assertNotEquals(delayedReply, activeId(workName))
    }

    @Test fun unknownSenderReplyDeliversDirectlyOnceAndPollsWhenQueued() = runBlocking {
        val eventId = "00000000-0000-4000-8000-000000009101"
        val questionId = "00000000-0000-4000-8000-000000009102"
        val replyId = "00000000-0000-4000-8000-000000009103"
        val rowId = db.notificationDao().insertOrIgnore(
            RawNotificationEntity(
                deviceId = "fictional", packageName = "com.bca.mybca.omni.android", appLabel = "myBCA",
                postTime = 1_000L, title = "Transfer masuk", payloadHash = "fictional-9101"
            )
        )
        val asked = IngestResultItem(
            payloadHash = "fictional-9101", eventId = eventId, status = "needs_confirmation",
            errorCode = "sender_confirmation_required",
            confirmation = ConfirmationQuestion("sender", questionId, "AN**RA**", "bca", AccountChoice("00000000-0000-4000-8000-000000009104", "BCA Contoh"), 50_000, "IDR")
        )
        assertTrue(NotificationResults(context, db, scheduleFollowUp = { _, _ -> }).consume(db.notificationDao().getById(rowId)!!, asked, pairing))
        db.senderReplyDao().insert(SenderReplyEntity(replyId, rowId, pairing, eventId, questionId, "unknown", null))

        server.enqueue(
            MockResponse().setResponseCode(200).setBody(
                """{"ok":true,"result":{"payload_hash":"fictional-9101","event_id":"$eventId","status":"queued"}}"""
            )
        )

        var polledDirect = 0
        val delivery = SenderReplyDelivery(
            context, db,
            scheduleRetry = { _, _, _ -> },
            scheduleCompletion = { _, _, _ -> },
            pollDirect = { polledDirect += 1 }
        )
        listOf(
            async(Dispatchers.IO) { delivery.deliver(replyId) },
            async(Dispatchers.IO) { delivery.deliver(replyId) }
        ).awaitAll()

        assertEquals(1, server.requestCount)
        val req = server.takeRequest()
        assertEquals("/api/ingest/notifications/$eventId/confirm-sender", req.path)
        assertTrue(req.body.readUtf8().contains("\"action\":\"unknown\""))
        assertEquals("accepted", db.senderReplyDao().get(replyId)?.state)
        assertEquals(1, polledDirect)
    }

    @Test fun flushNowAndOverdueRecoverPreemptDelayedReply() = runBlocking {
        val eventId = "00000000-0000-4000-8000-000000009201"
        val questionId = "00000000-0000-4000-8000-000000009202"
        val replyId = "00000000-0000-4000-8000-000000009203"
        val rowId = db.notificationDao().insertOrIgnore(
            RawNotificationEntity(
                deviceId = "fictional", packageName = "com.bca.mybca.omni.android", appLabel = "myBCA",
                postTime = 2_000L, title = "Transfer masuk", payloadHash = "fictional-9201"
            )
        )
        db.senderReplyDao().insert(
            SenderReplyEntity(
                replyId = replyId, rowId = rowId, pairingContext = pairing, eventId = eventId,
                questionId = questionId, action = "unknown", name = null, state = "queued",
                attempt = 4, nextAttemptAt = System.currentTimeMillis() + 3_600_000L
            )
        )
        SyncScheduler.enqueueSenderReply(context, replyId, delayMillis = 3_600_000L)
        val delayedId = activeId("sender_reply_$replyId")

        val delivered = mutableListOf<String>()
        val replaced = mutableListOf<Pair<String, Long>>()
        val replies = SenderReplies(
            context, db,
            schedule = { _, _ -> },
            showQueued = { _, _ -> },
            scheduleReplace = { id, delay ->
                replaced += id to delay
                SyncScheduler.enqueueSenderReply(context, id, delay, replace = true)
            },
            deliverNow = { delivered += it }
        )

        assertEquals(1, replies.flushNow())
        assertEquals(listOf(replyId to 0L), replaced)
        assertEquals(listOf(replyId), delivered)
        assertEquals(0L, db.senderReplyDao().get(replyId)?.nextAttemptAt)
        assertNotEquals(delayedId, activeId("sender_reply_$replyId"))

        // Overdue reply on app cold-start recovery also replaces and delivers immediately.
        db.senderReplyDao().defer(replyId, "queued", 2, System.currentTimeMillis() - 10_000L, "network_unavailable")
        delivered.clear()
        replaced.clear()
        replies.recover()
        assertEquals(listOf(replyId to 0L), replaced)
        assertEquals(listOf(replyId), delivered)
    }

    @Test fun syncNowReplacesBackedOffWorkForAllOutboxes() = runBlocking {
        SyncScheduler.enqueueImmediateSync(context)
        SyncScheduler.enqueueTextCaptures(context)
        val firstNotif = activeId(SyncScheduler.IMMEDIATE_SYNC_WORK)
        val firstText = activeId(SyncScheduler.TEXT_CAPTURE_WORK)

        val vm = CompanionViewModel(context as Application, db)
        vm.syncNow()

        assertNotEquals(firstNotif, activeId(SyncScheduler.IMMEDIATE_SYNC_WORK))
        assertNotEquals(firstText, activeId(SyncScheduler.TEXT_CAPTURE_WORK))
        val previousNotif = workManager.getWorkInfoById(firstNotif).get()
        assertTrue(previousNotif == null || previousNotif.state == WorkInfo.State.CANCELLED)
    }

    @Test fun queuedSenderQuestionOffersKirimSekarangButton() {
        var retried = 0
        val question = ConfirmationQuestion(
            "sender", "00000000-0000-4000-8000-000000009301", "AN**RA**", "bca",
            AccountChoice("00000000-0000-4000-8000-000000009302", "BCA Contoh"), 50_000, "IDR"
        )
        compose.setContent {
            CompanionTheme(dark = false) {
                SenderQuestionControls(
                    question = question,
                    replyState = "queued",
                    busy = false,
                    canAnswer = true,
                    onRetryPending = { retried += 1 },
                    onAnswer = {}
                )
            }
        }
        compose.onNodeWithText("Balasan tersimpan; menunggu server.").assertIsDisplayed()
        compose.onNodeWithText("Kirim sekarang").assertIsDisplayed().performClick()
        assertEquals(1, retried)
    }
}
