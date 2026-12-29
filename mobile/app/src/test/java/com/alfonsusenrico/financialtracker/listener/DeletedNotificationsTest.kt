package com.alfonsusenrico.financialtracker.listener

import android.Manifest
import android.app.Application
import android.app.NotificationManager
import android.content.Context
import android.os.Looper
import android.util.Log
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.work.Configuration
import androidx.work.WorkInfo
import androidx.work.WorkManager
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.WorkManagerTestInitHelper
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.EVENT
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.HASH
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.QUESTION
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.resultJson
import com.alfonsusenrico.financialtracker.listener.data.capture.CaptureFingerprint
import com.alfonsusenrico.financialtracker.listener.data.capture.CaptureStore
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.model.SenderReplyEntity
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationResults
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationSubmission
import com.alfonsusenrico.financialtracker.listener.data.sync.PurposeAnswers
import com.alfonsusenrico.financialtracker.listener.data.sync.SenderReplyDelivery
import com.alfonsusenrico.financialtracker.listener.service.CaptureOutcome
import com.alfonsusenrico.financialtracker.listener.service.CaptureReason
import com.alfonsusenrico.financialtracker.listener.service.NotificationProcessor
import com.alfonsusenrico.financialtracker.listener.ui.shell.CompanionViewModel
import com.google.gson.Gson
import com.google.gson.JsonParser
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import java.util.concurrent.CopyOnWriteArrayList

/** A notification deleted on the phone stays deleted, whatever the server or the drawer brings later. */
@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class DeletedNotificationsTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val manager = context.getSystemService(NotificationManager::class.java)
    private lateinit var db: AppDatabase
    private lateinit var server: MockWebServer
    private lateinit var pairing: String
    private val dao get() = db.notificationDao()
    private val results get() = NotificationResults(context, db, scheduleFollowUp = { _, _ -> })

    /** The payload hashes of every submission, in order. */
    private val submitted = CopyOnWriteArrayList<List<String>>()
    private var answersReceived = 0
    @Volatile private var beforeReply: () -> Unit = {}

    @Before fun open() = runBlocking {
        WorkManagerTestInitHelper.initializeTestWorkManager(
            context, Configuration.Builder().setMinimumLoggingLevel(Log.DEBUG).setExecutor(SynchronousExecutor()).build()
        )
        shadowOf(context as Application).grantPermissions(Manifest.permission.POST_NOTIFICATIONS)
        server = MockWebServer().apply { dispatcher = Tracker(); start() }
        TestEndpoint.set(context, server.url("/").toString())
        AppPreferences(context).apiKey = "fictional-deletion-key"
        pairing = AppPreferences(context).pairingContext
        // The sender and the view model open the app's database, so the test uses it too, emptied first.
        db = AppDatabase.getDatabase(context)
        withContext(Dispatchers.IO) { db.clearAllTables() }
    }

    @After fun close() {
        server.shutdown()
        AppPreferences(context).apiKey = ""
    }

    /** Records every submitted notification, the same one for the same payload hash. */
    private inner class Tracker : Dispatcher() {
        override fun dispatch(request: RecordedRequest): MockResponse {
            if (request.path.orEmpty().endsWith("/answer-purpose")) {
                answersReceived++
                return MockResponse().setBody("""{"ok": true, "result": ${resultJson(question = null)}}""")
            }
            val hashes = JsonParser.parseString(request.body.readUtf8()).asJsonObject["events"].asJsonArray
                .map { it.asJsonObject["payload_hash"].asString }
            submitted.add(hashes)
            beforeReply()
            val items = hashes.joinToString(",") { recordedJson(it) }
            return MockResponse().setBody("""{"ok": true, "results": [$items]}""")
        }
    }

    private fun recordedJson(hash: String): String {
        if (hash == HASH) return resultJson(question = null)
        val event = "00000000-0000-4000-8000-" + (hash.hashCode().toLong() and 0xffffffffL).toString().padStart(12, '0')
        return resultJson(question = null).replace(HASH, hash).replace(EVENT, event)
    }

    private fun result(json: String) = Gson().fromJson(json, IngestResultItem::class.java)
    private fun queued() = result("""{"payload_hash": "$HASH", "event_id": "$EVENT", "status": "queued"}""")

    private suspend fun insert(hash: String = HASH) = dao.insertOrIgnore(RawNotificationEntity(
        deviceId = "fictional", packageName = "com.bca.mybca.omni.android", appLabel = "myBCA",
        postTime = System.currentTimeMillis(), title = "Financial Diary", payloadHash = hash
    ))

    private suspend fun status(id: Long) = dao.getById(id)!!.processingStatus
    private suspend fun listed() = dao.getAllNotificationsFlow().first().map { it.id }

    // --- Replies that arrive after the deletion ---

    @Test fun aReplyToARunningSendLeavesTheRowDeleted() = runBlocking {
        val id = insert()
        beforeReply = { runBlocking { assertEquals(1, dao.dismiss(id)) } }
        assertEquals(NotificationSubmission.Outcome.SUBMITTED, NotificationSubmission(context).submitPending())

        assertEquals("dismissed", status(id))
        assertTrue(listed().isEmpty())
        assertTrue(manager.activeNotifications.isEmpty())
        // The reply counts as handled, so the deleted row is not sent again.
        assertEquals(NotificationSubmission.Outcome.NOTHING, NotificationSubmission(context).submitPending())
        assertEquals(listOf(listOf(HASH)), submitted)
    }

    @Test fun aCheckThatEndsAfterTheDeletionLeavesTheRowDeleted() = runBlocking {
        val id = insert()
        assertTrue(results.consume(dao.getById(id)!!, queued(), pairing))
        val checked = dao.getById(id)!!
        assertEquals(1, dao.dismiss(id))

        assertTrue(results.consume(checked, result(resultJson()), pairing))
        assertEquals("dismissed", status(id))
        for (terminal in listOf(false, true)) {
            results.defer(checked, "server_unavailable", terminal)
            assertEquals("dismissed", status(id))
            assertNull(dao.getById(id)!!.nextCheckAt)
        }
        results.deliverPendingAlerts(pairing)
        assertTrue(manager.activeNotifications.isEmpty())
        assertTrue(dao.getNeedsAnswerFlow().first().isEmpty())
    }

    @Test fun aSavedAnswerIsDeliveredOnceAndTheRowStaysDeleted() = runBlocking {
        val id = insert()
        assertTrue(results.consume(dao.getById(id)!!, result(resultJson()), pairing))
        val answers = PurposeAnswers(context, db, schedule = { _, _, _ -> }, results = results, deliverNow = {})
        assertTrue(answers.enqueue(id, QUESTION, "s1", null).queued)
        val reply = db.senderReplyDao().forQuestion(pairing, EVENT, QUESTION)!!
        assertEquals(1, dao.dismiss(id))
        manager.cancelAll()

        repeat(2) { answers.deliver(reply.replyId) }
        assertEquals(1, answersReceived)
        assertEquals("accepted", db.senderReplyDao().get(reply.replyId)!!.state)
        assertEquals("dismissed", status(id))
        assertTrue(manager.activeNotifications.isEmpty())
    }

    @Test fun aRefusedSavedAnswerPostsNothingForADeletedRow() = runBlocking {
        val id = insert()
        assertTrue(results.consume(dao.getById(id)!!, result(resultJson()), pairing))
        val answers = PurposeAnswers(context, db, schedule = { _, _, _ -> }, results = results, deliverNow = {})
        assertTrue(answers.enqueue(id, QUESTION, "s1", null).queued)
        assertEquals(1, dao.dismiss(id))
        manager.cancelAll()
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest) = MockResponse().setResponseCode(422).setBody("""{"ok": false}""")
        }
        answers.deliver(db.senderReplyDao().forQuestion(pairing, EVENT, QUESTION)!!.replyId)
        assertTrue(manager.activeNotifications.isEmpty())
        assertEquals("dismissed", status(id))
    }

    @Test fun aRefusedSenderAnswerPostsNothingForADeletedRow() = runBlocking {
        val id = insert()
        val asked = result("""{"payload_hash": "$HASH", "event_id": "$EVENT", "status": "needs_confirmation",
            "error_code": "sender_confirmation_required", "confirmation": {"type": "sender", "question_id": "$QUESTION",
            "masked_sender": "AN**RA**", "institution": "bca", "receiving_account": {"id": "$EVENT", "label": "BCA Contoh"},
            "amount": 112590, "currency": "IDR"}}""")
        assertTrue(results.consume(dao.getById(id)!!, asked, pairing))
        db.senderReplyDao().insert(SenderReplyEntity(
            replyId = "00000000-0000-4000-8000-000000000301", pairingContext = pairing, eventId = EVENT,
            questionId = QUESTION, rowId = id, action = "name", name = "Nama Contoh"
        ))
        assertEquals(1, dao.dismiss(id))
        manager.cancelAll()
        server.dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest) = MockResponse().setResponseCode(422).setBody("""{"ok": false}""")
        }
        SenderReplyDelivery(context, db).deliver("00000000-0000-4000-8000-000000000301")
        assertEquals("invalid", db.senderReplyDao().get("00000000-0000-4000-8000-000000000301")!!.state)
        assertTrue(manager.activeNotifications.isEmpty())
        assertEquals("dismissed", status(id))
    }

    // --- "Urungkan" ---

    /** Runs view-model work until [done] holds or five seconds pass. */
    private fun settle(done: suspend () -> Boolean) {
        val until = System.currentTimeMillis() + 5_000
        while (!runBlocking { done() } && System.currentTimeMillis() < until) {
            shadowOf(Looper.getMainLooper()).idle()
            Thread.sleep(20)
        }
        shadowOf(Looper.getMainLooper()).idle()
    }

    private fun refreshes() = WorkManager.getInstance(context)
        .getWorkInfosForUniqueWork("notification_completion_$EVENT").get().filter { it.state == WorkInfo.State.ENQUEUED }

    @Test fun undoSendsARowTheServerRecordedMeanwhileAndShowsThatRecord() {
        val id = runBlocking { insert() }
        val previous = runBlocking { dao.getById(id)!! }
        beforeReply = { runBlocking { dao.dismiss(id) } }
        runBlocking { NotificationSubmission(context).submitPending() }
        beforeReply = {}

        CompanionViewModel(context as Application, db).undoDelete(previous)
        settle { status(id) == "recorded" }
        runBlocking {
            assertEquals("recorded", status(id))
            assertEquals(EVENT, dao.getById(id)!!.backendEventId)
            assertEquals(listOf(id), listed())
        }
        assertEquals(listOf(listOf(HASH), listOf(HASH)), submitted)
    }

    @Test fun undoRefreshesASentRow() {
        val (id, previous) = runBlocking {
            val id = insert()
            assertTrue(results.consume(dao.getById(id)!!, queued(), pairing))
            id to dao.getById(id)!!.also { dao.dismiss(id) }
        }
        assertTrue(refreshes().isEmpty())
        CompanionViewModel(context as Application, db).undoDelete(previous)
        settle { refreshes().isNotEmpty() }
        assertEquals("queued", runBlocking { status(id) })
        assertEquals(1, refreshes().size)
        assertTrue(submitted.isEmpty())
    }

    @Test fun undoOnlyRestoresAKeptRow() {
        val now = System.currentTimeMillis()
        val (id, previous) = runBlocking {
            val id = (capture(posting(now, outcome = CaptureOutcome.KEEP_LOCAL)) as CaptureStore.Result.Inserted).id
            id to dao.getById(id)!!.also { dao.dismiss(id) }
        }
        CompanionViewModel(context as Application, db).undoDelete(previous)
        settle { status(id) == null }
        assertEquals(listOf(id), runBlocking { dao.getLocalOnlyFlow().first().map { it.id } })
        assertTrue(submitted.isEmpty())
    }

    @Test fun undoBringsBackTheTextOfARowCleanedUpMeanwhile() {
        val old = posting(System.currentTimeMillis() - 10 * DAY, outcome = CaptureOutcome.KEEP_LOCAL)
        val (id, previous) = runBlocking {
            val id = (capture(old) as CaptureStore.Result.Inserted).id
            id to dao.getById(id)!!.also { dao.dismiss(id); cleanUp() }
        }
        CompanionViewModel(context as Application, db).undoDelete(previous)
        settle { dao.getById(id)?.processingStatus == null }
        val restored = runBlocking { dao.getById(id) }
        assertEquals(old.title, restored?.title)
        assertEquals(old.bodyText, restored?.bodyText)
    }

    // --- The notification drawer ---

    private val payment = "Kamu baru aja bayar Rp45.000 ke Contoh pake GoPay"

    private fun posting(
        postTime: Long, packageName: String = "com.gojek.gopay", outcome: CaptureOutcome = CaptureOutcome.SEND,
        key: String = "0|$packageName|7|null|10"
    ) = RawNotificationEntity(
        deviceId = "fictional", packageName = packageName, appLabel = "GoPay", notificationKey = key,
        title = "Pembayaran berhasil", bodyText = payment, postTime = postTime, rawExtrasJson = """{"text": "$payment"}""",
        payloadHash = NotificationProcessor.computePayloadHash(packageName, "Pembayaran berhasil", payment, postTime),
        captureOutcome = outcome.code, captureReason = CaptureReason.RECOGNISED_TRANSACTION, notificationWhen = postTime - 50,
        contentFingerprint = CaptureFingerprint.content("Pembayaran berhasil", payment, null),
        normalizedFingerprint = CaptureFingerprint.normalized("Pembayaran berhasil", payment, null),
        expectedAmount = 45_000.0, expectedCounterparty = "Contoh", labelNotes = "Contoh"
    )

    private suspend fun capture(row: RawNotificationEntity) = CaptureStore(db).store(row, isGroupSummary = false)

    /** The clean-up runs with an accepted submission. */
    private suspend fun cleanUp() {
        insert("fictional-other-${System.nanoTime()}")
        assertEquals(NotificationSubmission.Outcome.SUBMITTED, NotificationSubmission(context).submitPending())
    }

    private suspend fun deleted(row: RawNotificationEntity): Long {
        val id = (capture(row) as CaptureStore.Result.Inserted).id
        assertEquals(1, dao.dismiss(id))
        return id
    }

    @Test fun aDeletedNotificationStillInTheDrawerIsNotCapturedAgain() = runBlocking {
        for ((index, outcome) in listOf(CaptureOutcome.SEND, CaptureOutcome.KEEP_LOCAL).withIndex()) {
            val row = posting(System.currentTimeMillis() - (10 + index) * DAY, outcome = outcome)
            val id = deleted(row)
            cleanUp()
            assertEquals(CaptureStore.Result.Reposted(id), capture(row))
            assertEquals("dismissed", status(id))
            // Without a posting identity the payload hash alone still recognises it.
            assertEquals(CaptureStore.Result.AlreadyStored, capture(row.copy(notificationKey = null)))
        }
        assertTrue(dao.getUnsyncedNotifications(pairing).isEmpty())
        assertTrue(dao.getLocalOnlyFlow().first().isEmpty())
    }

    @Test fun theSiblingAppsCopyOfADeletedNotificationIsStillADuplicate() = runBlocking {
        val posted = System.currentTimeMillis() - 10 * DAY
        deleted(posting(posted))
        cleanUp()
        val copy = capture(posting(posted + 1_000, packageName = "com.gojek.app")) as CaptureStore.Result.Inserted
        assertEquals(CaptureOutcome.DROP.code, copy.outcome)
    }

    @Test fun theSameWordingPostedLaterIsANewCapture() = runBlocking {
        deleted(posting(System.currentTimeMillis() - 10 * DAY))
        cleanUp()
        val later = capture(posting(System.currentTimeMillis())) as CaptureStore.Result.Inserted
        assertEquals(CaptureOutcome.SEND.code, later.outcome)
        assertEquals(listOf(later.id), dao.getUnsyncedNotifications(pairing).map { it.id })
    }

    @Test fun aDeletedRowLosesItsContentAfterThreeDaysAndIsForgottenAfterNinety() = runBlocking {
        val now = System.currentTimeMillis()
        val recent = deleted(posting(now - 2 * DAY))
        val older = deleted(posting(now - 4 * DAY))
        val forgotten = deleted(posting(now - 91 * DAY))
        cleanUp()

        assertEquals(payment, dao.getById(recent)!!.bodyText)
        assertNull(dao.getById(forgotten))
        val erased = dao.getById(older)
        assertNotNull(erased)
        val content = with(erased!!) {
            listOf(title, bodyText, bigText, subText, summaryText, rawExtrasJson, resultJson, sourcePocketOptionsJson,
                expectedAmount, expectedCounterparty, labelNotes)
        }
        assertTrue(content.toString(), content.all { it == null })
        assertTrue("No other column holds the text", "Contoh" !in erased.toString() && "45" + ".000" !in erased.toString())
    }

    @Test fun deletedRowsNeitherExpireWithHistoryNorPushItOut() = runBlocking {
        val now = System.currentTimeMillis()
        val history = insert("fictional-history")
        assertTrue(results.consume(dao.getById(history)!!, result(recordedJson("fictional-history")), pairing))
        val ids = (1..5).map { deleted(posting(now + it * 1_000L, key = "newer-$it")) }
        dao.pruneResolvedKeepLatest(1)
        assertNotNull("Newer deleted rows took the place of visible history", dao.getById(history))
        assertTrue(ids.all { dao.getById(it) != null })
    }

    @Test fun aRowWithAWaitingAnswerIsLeftAloneUntilItIsSettled() = runBlocking {
        val id = insert()
        assertTrue(results.consume(dao.getById(id)!!, result(resultJson()), pairing))
        val answers = PurposeAnswers(context, db, schedule = { _, _, _ -> }, results = results, deliverNow = {})
        assertTrue(answers.enqueue(id, QUESTION, "s1", null).queued)
        withContext(Dispatchers.IO) {
            db.openHelper.writableDatabase.execSQL("UPDATE raw_notifications SET post_time = ${System.currentTimeMillis() - 100 * DAY} WHERE id = $id")
        }
        assertEquals(1, dao.dismiss(id))
        cleanUp()
        assertEquals("Financial Diary", dao.getById(id)?.title)
        // Once the answer is settled, even as refused, nothing holds the old row back.
        val reply = db.senderReplyDao().forQuestion(pairing, EVENT, QUESTION)!!
        db.senderReplyDao().defer(reply.replyId, "failed", 1, 0, "fictional")
        cleanUp()
        assertNull(dao.getById(id))
    }

    private companion object {
        const val DAY = 24L * 60 * 60 * 1000
    }
}
