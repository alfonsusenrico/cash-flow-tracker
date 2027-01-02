package com.alfonsusenrico.financialtracker.listener

import android.app.NotificationManager
import android.content.Context
import androidx.room.Room
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.model.SenderReplyEntity
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.data.reminder.EveningReminderNotifier
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationResults
import com.alfonsusenrico.financialtracker.listener.data.sync.OpenItemCheck
import com.alfonsusenrico.financialtracker.listener.data.sync.OpenItemCheck.Outcome
import com.alfonsusenrico.financialtracker.listener.ui.UiFixtures
import com.google.gson.Gson
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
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

/** One request for every open question and row under review, and what its results do to the rows. */
@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class OpenItemCheckTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val manager = context.getSystemService(NotificationManager::class.java)
    private val tracker = ResultsTracker()
    private val oneByOne = mutableListOf<String>()
    private val completions = mutableListOf<String>()
    private val cleared = mutableListOf<String>()
    private lateinit var db: AppDatabase
    private lateinit var pairing: String

    @Before fun open() {
        AppPreferences(context).apply {
            TestEndpoint.set(context, tracker.server.url("/").toString())
            apiKey = "fictional-open-items-key"
        }
        pairing = AppPreferences(context).pairingContext
        db = Room.inMemoryDatabaseBuilder(context, AppDatabase::class.java).build()
    }

    @After fun close() {
        db.close()
        tracker.server.shutdown()
        AppPreferences(context).apiKey = ""
        EveningReminderNotifier.cancel(context)
    }

    private val results get() = NotificationResults(
        context, db, postConfirmation = { _, _ -> true }, clearConfirmation = { cleared.add(it) },
        postPurpose = { _, _, _ -> true }, scheduleFollowUp = { _, _ -> }
    ) { _: IngestResultItem, _: Boolean -> true }

    private suspend fun check(): Outcome = OpenItemCheck(
        context, db, results, checkOne = { oneByOne.add(it) }, scheduleCompletion = { event, _ -> completions.add(event) }
    ).run()

    private suspend fun store(row: RawNotificationEntity): RawNotificationEntity {
        val id = db.notificationDao().insertOrIgnore(row.copy(pairingContext = pairing))
        return stored(id)
    }

    private suspend fun stored(id: Long) = db.notificationDao().getById(id)!!

    /** An "Apa ini?" question of its own. */
    private suspend fun question(n: Int): RawNotificationEntity {
        val row = UiFixtures.purpose(id = n.toLong())
        val json = row.resultJson!!.replace(UiFixtures.uuid(1), UiFixtures.uuid(n)).replace(UiFixtures.uuid(901), UiFixtures.uuid(900 + n))
            .replace("fictional:1", "fictional:$n")
        return store(row.copy(
            backendEventId = UiFixtures.uuid(n), resultJson = json, purposeQuestionId = UiFixtures.uuid(900 + n), recordKey = "fictional:$n"
        ))
    }

    private suspend fun waiting() = db.notificationDao().getNeedsAnswerFlow().first().map { it.id }.toSet()

    @Test fun fourQuestionsSettledOnTheWebLeaveTogetherAfterOneRequest() = runBlocking {
        val rows = (11..14).map { question(it) }
        rows.forEach { tracker.settled(it) }
        val seen = CopyOnWriteArrayList<Int>()
        val watching = launch { db.notificationDao().getNeedsAnswerFlow().collect { seen += it.size } }
        withTimeout(5_000) { while (seen.isEmpty()) kotlinx.coroutines.delay(10) }

        assertEquals(Outcome.CHECKED, check())

        withTimeout(5_000) { while (seen.last() != 0) kotlinx.coroutines.delay(10) }
        watching.cancel()
        assertEquals(listOf(4, 0), seen.distinct())
        assertEquals(listOf("POST ${ResultsTracker.PATH}"), tracker.paths)
        assertEquals(rows.map { it.backendEventId }.toSet(), tracker.asked.single().toSet())
        rows.forEach { assertEquals("Selesai di web", Gson().fromJson(stored(it.id).resultJson, IngestResultItem::class.java).description) }
    }

    @Test fun eachRowFollowsItsOwnResult() = runBlocking {
        val settled = question(11)
        val open = question(12)
        val gone = question(13)
        val unread = question(14)
        val sender = store(UiFixtures.sender())
        val review = store(UiFixtures.review())
        listOf(settled, sender, review).forEach { tracker.settled(it) }
        tracker.unchanged(open)
        tracker.unreadable(unread)

        assertEquals(Outcome.CHECKED, check())

        assertEquals(setOf(open.id, gone.id, unread.id), waiting())
        assertEquals(1, stored(open.id).checkAttempt)
        assertNotNull(stored(open.id).nextCheckAt)
        // Unknown to the tracker: the question stays, and its own checks end, as after a 404.
        assertNull(stored(gone.id).nextCheckAt)
        assertEquals("recorded", stored(gone.id).processingStatus)
        assertEquals(unread, stored(unread.id))
        assertEquals("recorded", stored(sender.id).processingStatus)
        assertTrue(sender.backendEventId in cleared)
        assertEquals("recorded", stored(review.id).processingStatus)
        assertEquals(1, tracker.asked.size)
    }

    @Test fun aRowDeletedWhileTheRequestRunsStaysDeleted() = runBlocking {
        val deleted = question(11)
        val other = question(12)
        listOf(deleted, other).forEach { tracker.settled(it) }
        tracker.meanwhile = { runBlocking { assertEquals(1, db.notificationDao().dismiss(deleted.id)) } }

        assertEquals(Outcome.CHECKED, check())

        assertEquals("dismissed", stored(deleted.id).processingStatus)
        assertNull(stored(other.id).purposeQuestionId)
    }

    @Test fun anAnswerAcceptedWhileTheRequestRunsIsNotUndone() = runBlocking {
        val row = question(11)
        tracker.unchanged(row)
        tracker.meanwhile = {
            runBlocking {
                val accepted = Gson().fromJson(row.resultJson, IngestResultItem::class.java)
                    .copy(payloadHash = row.payloadHash, question = null, description = "Jawaban dari ponsel")
                assertTrue(results.consume(row, accepted, pairing))
            }
        }

        assertEquals(Outcome.CHECKED, check())

        assertNull(stored(row.id).purposeQuestionId)
        assertTrue(stored(row.id).resultJson!!.contains("Jawaban dari ponsel"))
    }

    @Test fun anUnsentAnswerToASettledQuestionIsClosed() = runBlocking {
        val row = question(11)
        db.senderReplyDao().insert(SenderReplyEntity(
            replyId = UiFixtures.uuid(801), rowId = row.id, pairingContext = pairing, eventId = row.backendEventId!!,
            questionId = row.purposeQuestionId!!, action = "text", name = null, answerKind = "purpose", answerText = "bensin"
        ))
        tracker.settled(row)
        check()
        assertEquals("closed", db.senderReplyDao().get(UiFixtures.uuid(801))!!.state)
    }

    @Test fun aFailedCheckChangesNoRow() = runBlocking {
        val rows = listOf(question(11), store(UiFixtures.sender()), store(UiFixtures.review()))
        for (code in listOf(401, 403, 422, 429, 503)) {
            tracker.status = code
            assertEquals(Outcome.FAILED, check())
        }
        tracker.status = 200
        for (body in listOf("not json", """{"ok": true}""", """{"ok": false, "results": []}""")) {
            tracker.body = body
            assertEquals(Outcome.FAILED, check())
        }
        tracker.server.shutdown()
        assertEquals(Outcome.FAILED, check())
        rows.forEach { assertEquals(it, stored(it.id)) }
        assertTrue(oneByOne.isEmpty())
    }

    @Test fun anOlderTrackerIsAskedOneAtATime() = runBlocking {
        val rows = listOf(question(11), store(UiFixtures.review()))
        for (code in listOf(404, 405)) {
            oneByOne.clear()
            tracker.status = code
            assertEquals(Outcome.ONE_BY_ONE, check())
            assertEquals(rows.map { it.backendEventId }, oneByOne)
        }
        rows.forEach { assertEquals(it, stored(it.id)) }
    }

    @Test fun anEventProcessedAgainIsFollowedUntilItIsDone() = runBlocking {
        val row = store(UiFixtures.review())
        tracker.queued(row)
        check()
        assertEquals("queued", stored(row.id).processingStatus)
        assertEquals(listOf(row.backendEventId), completions)
    }

    @Test fun nothingOpenMakesNoRequest() = runBlocking {
        store(UiFixtures.recorded(20, "Kopi Contoh", 32_000))
        assertEquals(Outcome.NOTHING_OPEN, check())
        AppPreferences(context).apiKey = ""
        question(11)
        assertEquals(Outcome.NOTHING_OPEN, check())
        assertTrue(tracker.paths.isEmpty())
    }

    @Test fun aReminderAlreadyShownGoesAwayOnceNothingLightIsLeft() = runBlocking {
        shadowOf(context as android.app.Application).grantPermissions(android.Manifest.permission.POST_NOTIFICATIONS)
        val rows = listOf(question(11), question(12))
        assertTrue(EveningReminderNotifier.post(context, 2))
        tracker.settled(rows[0])
        tracker.unchanged(rows[1])
        check()
        assertEquals(1, shadowOf(manager).size())
        tracker.settled(rows[1])
        check()
        assertEquals(0, shadowOf(manager).size())
    }
}
