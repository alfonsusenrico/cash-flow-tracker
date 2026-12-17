package com.alfonsusenrico.financialtracker.listener

import android.app.KeyguardManager
import android.content.Context
import android.content.Intent
import androidx.core.app.NotificationCompat
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.EVENT
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.HASH
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.JAGO_ACCOUNT
import com.alfonsusenrico.financialtracker.listener.PurposeFixtures.SOURCE_QUESTION
import com.alfonsusenrico.financialtracker.listener.data.network.model.AccountChoice
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.network.model.MappingProposal
import com.alfonsusenrico.financialtracker.listener.data.sync.AnswerAttempts
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationResults
import com.alfonsusenrico.financialtracker.listener.receiver.SourcePocketAnswerReceiver
import com.alfonsusenrico.financialtracker.listener.service.MappingConfirmationNotifier
import com.alfonsusenrico.financialtracker.listener.service.TransactionNotifier
import com.google.gson.Gson
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config

@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class Batch1NotificationPrivacyAndQuickActionsTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private lateinit var harness: AnswerPathHarness
    private var rowId = 0L
    private val tag = "source-pocket:$EVENT"
    private val pocketOne = "00000000-0000-4000-8000-000000000701"
    private val pocketTwo = "00000000-0000-4000-8000-000000000702"

    @Before fun open() = runBlocking {
        harness = AnswerPathHarness(context)
        rowId = harness.insertRow(HASH)
    }

    @After fun close() = harness.close()

    private fun quickOptionsJson(): String =
        """{"payload_hash": "$HASH", "event_id": "$EVENT", "status": "needs_confirmation",
            "error_code": "source_pocket_confirmation_required", "confirmation": {"type": "source_pocket",
            "question_id": "$SOURCE_QUESTION", "institution": "jago", "amount": 125000, "currency": "IDR",
            "destination_label": "Andra",
            "jago_account": {"id": "$JAGO_ACCOUNT", "label": "Bank Jago"},
            "suggested_account_id": "$pocketOne",
            "quick_options": [
                {"id": "$pocketOne", "label": "Dana Darurat"},
                {"id": "$pocketTwo", "label": "Main Pocket"}
            ]}}"""

    private fun postWithQuickOptions() = runBlocking {
        val item = Gson().fromJson(quickOptionsJson(), IngestResultItem::class.java)
        NotificationResults(context, harness.db, scheduleFollowUp = { _, _ -> })
            .consume(harness.db.notificationDao().getById(rowId)!!, item, harness.pairing)
    }

    @Test fun transactionAndMappingAlertsHideAmountsOnLockscreen() = runBlocking {
        val row = harness.db.notificationDao().getById(rowId)!!.copy(expectedAmount = 250000.0)
        val recorded = IngestResultItem(
            payloadHash = HASH, eventId = EVENT, status = "recorded",
            recordKey = "notification:$EVENT", type = "expense", description = "Kafe Senja",
            source = "BCA Harian", amount = 250000L, currency = "IDR"
        )
        assertTrue(TransactionNotifier.notifyRecorded(context, recorded, activeOnly = false, rowId = rowId))
        val txNotif = harness.shown("notification:$EVENT")!!
        assertEquals(NotificationCompat.VISIBILITY_PRIVATE, txNotif.visibility)
        val txPublic = txNotif.publicVersion
        assertNotNull(txPublic)
        val txPublicTitle = txPublic.extras.getString(NotificationCompat.EXTRA_TITLE).orEmpty()
        assertFalse(txPublicTitle.contains("250"))
        assertFalse(txPublicTitle.contains("BCA"))

        val mapping = IngestResultItem(
            payloadHash = HASH, eventId = EVENT, status = "needs_confirmation",
            mappingProposal = MappingProposal(
                name = "GoPay Tabungan", role = "target", confidence = 0.72,
                proposed = AccountChoice(pocketOne, "GoPay")
            )
        )
        assertTrue(MappingConfirmationNotifier.post(context, row, mapping))
        val mapNotif = harness.shown("confirm:$EVENT")!!
        assertEquals(NotificationCompat.VISIBILITY_PRIVATE, mapNotif.visibility)
        val mapPublic = mapNotif.publicVersion
        assertNotNull(mapPublic)
        val mapPublicTitle = mapPublic.extras.getString(NotificationCompat.EXTRA_TITLE).orEmpty()
        assertFalse(mapPublicTitle.contains("250"))
        assertFalse(mapPublicTitle.contains("GoPay"))
    }

    @Test fun sourcePocketQuickOptionEnqueuesReplyFromNotificationBar() = runBlocking {
        postWithQuickOptions()
        val shown = harness.shown(tag)!!
        assertEquals(listOf("Dana Darurat", "Main Pocket", "Pilih lain"), shown.actions.map { it.title.toString() })
        val firstAction = shown.actions[0]
        val broadcastIntent = shadowOf(firstAction.actionIntent).savedIntent
        SourcePocketAnswerReceiver().onReceive(context, broadcastIntent)
        harness.settle {
            runBlocking { harness.db.senderReplyDao().forQuestion(harness.pairing, EVENT, SOURCE_QUESTION) } != null
        }
        val stored = harness.db.senderReplyDao().forQuestion(harness.pairing, EVENT, SOURCE_QUESTION)
        assertNotNull(stored)
        assertEquals("source_pocket", stored!!.answerKind)
        assertEquals(pocketOne, stored.accountId)
    }

    @Test fun lockedDeviceRefusesQuickOptionAndKeepsPromptAnswerable() = runBlocking {
        postWithQuickOptions()
        val keyguard = context.getSystemService(KeyguardManager::class.java)
        shadowOf(keyguard).setIsDeviceLocked(true)
        try {
            val firstAction = harness.shown(tag)!!.actions[0]
            val broadcastIntent = shadowOf(firstAction.actionIntent).savedIntent
            SourcePocketAnswerReceiver().onReceive(context, broadcastIntent)
            harness.settle {
                runBlocking { harness.db.answerAttemptDao().recentOutcomesFlow().first() }
                    .any { it.answerKind == AnswerAttempts.SOURCE_POCKET && it.outcome == AnswerAttempts.LOCKED }
            }
            assertNull(harness.db.senderReplyDao().forQuestion(harness.pairing, EVENT, SOURCE_QUESTION))
            assertEquals(3, harness.shown(tag)!!.actions.size)
        } finally {
            shadowOf(keyguard).setIsDeviceLocked(false)
        }
    }

    @Test fun malformedQuickOptionIntentIsTracedSafely() = runBlocking {
        SourcePocketAnswerReceiver().onReceive(context, Intent(SourcePocketAnswerReceiver.ACTION_ANSWER))
        harness.settle {
            runBlocking { harness.db.answerAttemptDao().recentOutcomesFlow().first() }
                .any { it.answerKind == AnswerAttempts.SOURCE_POCKET && it.outcome == AnswerAttempts.MALFORMED }
        }
        assertNull(harness.db.senderReplyDao().forQuestion(harness.pairing, EVENT, SOURCE_QUESTION))
    }
}
