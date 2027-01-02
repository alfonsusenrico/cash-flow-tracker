package com.alfonsusenrico.financialtracker.listener.ui

import android.app.Application
import android.os.Looper
import android.util.Log
import androidx.compose.ui.semantics.SemanticsProperties
import androidx.compose.ui.test.SemanticsMatcher
import androidx.compose.ui.test.hasContentDescription
import androidx.compose.ui.test.hasSetTextAction
import androidx.compose.ui.test.hasText
import androidx.compose.ui.test.junit4.createComposeRule
import androidx.compose.ui.test.onNodeWithContentDescription
import androidx.compose.ui.test.onNodeWithText
import androidx.compose.ui.test.performClick
import androidx.compose.ui.test.performScrollTo
import androidx.compose.ui.test.performTextInput
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.work.Configuration
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.WorkManagerTestInitHelper
import com.alfonsusenrico.financialtracker.listener.ResultsTracker
import com.alfonsusenrico.financialtracker.listener.TestApplication
import com.alfonsusenrico.financialtracker.listener.TestEndpoint
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.ui.capture.CaptureViewModel
import com.alfonsusenrico.financialtracker.listener.ui.shell.CompanionApp
import com.alfonsusenrico.financialtracker.listener.ui.shell.CompanionViewModel
import com.alfonsusenrico.financialtracker.listener.ui.shell.OPENING_WAIT_MILLIS
import com.alfonsusenrico.financialtracker.listener.ui.shell.PhoneState
import com.alfonsusenrico.financialtracker.listener.ui.theme.CompanionTheme
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.runBlocking
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Rule
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import java.util.concurrent.TimeUnit

/** Questions settled on the web, seen from the app: the short wait on opening, and a card the owner is typing in. */
@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class, qualifiers = "w411dp-h1600dp")
class SettledOnWebUiTest {
    @get:Rule val compose = createComposeRule()

    private val app = ApplicationProvider.getApplicationContext<Application>()
    private val tracker = ResultsTracker()
    private lateinit var database: ShellDatabase
    private val db get() = database.db
    private lateinit var purpose: RawNotificationEntity
    private lateinit var shop: RawNotificationEntity

    private val heading = SemanticsMatcher.keyIsDefined(SemanticsProperties.Heading)
    private val checking = hasText(CHECKING)
    private val settled = hasText("Sudah selesai di web") and heading

    @Before fun open() {
        WorkManagerTestInitHelper.initializeTestWorkManager(
            app, Configuration.Builder().setMinimumLoggingLevel(Log.DEBUG).setExecutor(SynchronousExecutor()).build()
        )
        AppPreferences(app).apply {
            TestEndpoint.set(app, tracker.server.url("/").toString())
            apiKey = "fictional-settled-key"
        }
        database = ShellDatabase(app, compose)
        purpose = store(UiFixtures.purpose())
        tracker.unchanged(purpose)
    }

    @After fun close() {
        database.close()
        tracker.server.shutdown()
        AppPreferences(app).apiKey = ""
    }

    private fun store(row: RawNotificationEntity): RawNotificationEntity = runBlocking {
        val id = db.notificationDao().insertOrIgnore(row.copy(pairingContext = AppPreferences(app).pairingContext))
        db.notificationDao().getById(id)!!
    }

    private fun shell(): CompanionViewModel {
        val viewModel = database.track(CompanionViewModel(app, db))
        val captures = database.track(CaptureViewModel(app, db))
        compose.setContent {
            CompanionTheme(dark = false) {
                CompanionApp(viewModel, captures, PhoneState(), now = { UiFixtures.at(UiFixtures.today, 10, 0) }, listener = MutableStateFlow(true))
            }
        }
        return viewModel
    }

    private fun waitFor(matcher: SemanticsMatcher) =
        compose.waitUntil(5_000) { compose.onAllNodes(matcher).fetchSemanticsNodes().isNotEmpty() }

    private fun waitGone(matcher: SemanticsMatcher) =
        compose.waitUntil(5_000) { compose.onAllNodes(matcher).fetchSemanticsNodes().isEmpty() }

    private fun type(text: String) {
        compose.onNodeWithText("Tulis sendiri").performScrollTo().performClick()
        compose.onNode(hasSetTextAction()).performScrollTo().performTextInput(text)
        compose.waitForIdle()
    }

    /** The app comes back a while later and asks again. */
    private fun comeBack(viewModel: CompanionViewModel) =
        compose.runOnIdle { viewModel.checkOpenItems(now = System.currentTimeMillis() + TimeUnit.HOURS.toMillis(1)) }

    private fun answersSent() = tracker.paths.filter { "answer-purpose" in it || "confirm-sender" in it }

    @Test fun openingWaitsForTheWebAndThenShowsOnlyWhatIsStillOpen() {
        tracker.settled(purpose)
        tracker.delayMillis = 400
        val viewModel = shell()
        compose.runOnIdle { viewModel.checkOpenItems() }
        waitFor(checking)
        compose.onNode(hasText("Apa ini?") and heading).assertDoesNotExist()
        waitFor(hasText("Nggak ada pertanyaan") and heading)
        compose.onNode(checking).assertDoesNotExist()
    }

    @Test fun aSlowCheckShowsTheStoredQuestionsAndUpdatesThemLater() {
        tracker.settled(purpose)
        tracker.delayMillis = 2_500
        val viewModel = shell()
        compose.runOnIdle { viewModel.checkOpenItems() }
        waitFor(checking)
        // The app's clock passes the wait while the tracker is still answering.
        shadowOf(Looper.getMainLooper()).idleFor(OPENING_WAIT_MILLIS, TimeUnit.MILLISECONDS)
        waitFor(hasText("Apa ini?") and heading)
        compose.onNode(checking).assertDoesNotExist()
        waitFor(hasText("Nggak ada pertanyaan") and heading)
    }

    @Test fun withoutTheTrackerTheStoredQuestionsShowAtOnce() {
        tracker.server.shutdown()
        val viewModel = shell()
        compose.runOnIdle { viewModel.checkOpenItems() }
        waitFor(hasText("Apa ini?") and heading)
        waitGone(checking)
    }

    @Test fun comingBackWithinAMinuteChecksWithoutHidingTheQuestions() {
        val viewModel = shell()
        compose.runOnIdle { viewModel.checkOpenItems() }
        waitFor(hasText("Apa ini?") and heading)
        tracker.delayMillis = 300
        compose.runOnIdle {
            viewModel.checkOpenItems()
            assertFalse(viewModel.checkingWeb.value)
        }
        compose.waitUntil(5_000) { tracker.asked.size == 2 }
    }

    @Test fun theQuestionSheetWaitsTooAndOpensAtAQuestionThatIsStillOpen() {
        shop = store(UiFixtures.shopPurpose())
        tracker.settled(purpose)
        tracker.unchanged(shop)
        tracker.delayMillis = 400
        val viewModel = shell()
        compose.runOnIdle {
            viewModel.checkOpenItems()
            viewModel.requestQuestions()
        }
        waitFor(hasText("Pertanyaan") and heading)
        waitFor(hasText("Termasuk apa?") and heading)
        waitFor(hasText("1 dari 1 menunggu"))
        compose.onNodeWithText("Ditutup").assertDoesNotExist()
    }

    @Test fun aCardBeingTypedInStaysOnTheHubWithItsTextAndIsNotSent() {
        shop = store(UiFixtures.shopPurpose())
        tracker.unchanged(shop)
        val viewModel = shell()
        waitFor(hasText("Apa ini?") and heading)
        type("sewa lapangan contoh")

        tracker.settled(purpose)
        comeBack(viewModel)
        compose.runOnIdle { assertTrue(viewModel.draft.value != null) }

        waitFor(settled)
        compose.onNodeWithText("sewa lapangan contoh", substring = true).assertExists()
        compose.onNodeWithText("Jawaban yang kamu tulis tidak dikirim.").assertExists()
        assertTrue(answersSent().isEmpty())
        // The owner moves on to the question that is still open.
        compose.onNodeWithText("Berikutnya · 1 lagi").performScrollTo().performClick()
        waitFor(hasText("Termasuk apa?") and heading)
        compose.onNode(settled).assertDoesNotExist()
    }

    @Test fun theLastQuestionSettledWhileTypingStaysUntilTheOwnerAgrees() {
        val viewModel = shell()
        waitFor(hasText("Apa ini?") and heading)
        type("bensin contoh")
        tracker.settled(purpose)
        comeBack(viewModel)
        waitFor(settled)
        compose.onNodeWithText("Nggak ada pertanyaan").assertDoesNotExist()
        compose.onNodeWithText("Oke").performScrollTo().performClick()
        waitFor(hasText("Nggak ada pertanyaan") and heading)
    }

    @Test fun aCardBeingTypedInStaysInTheQuestionSheet() {
        val viewModel = shell()
        compose.runOnIdle { viewModel.requestOpen(purpose.id) }
        waitFor(hasText("1 dari 1 menunggu"))
        type("bensin contoh")
        tracker.settled(purpose)
        comeBack(viewModel)
        waitFor(settled)
        compose.onNodeWithText("bensin contoh", substring = true).assertExists()
        assertTrue(answersSent().isEmpty())
    }

    @Test fun whatWasTypedOnTheHubContinuesInTheQuestionSheetAndBack() {
        val viewModel = shell()
        waitFor(hasText("Apa ini?") and heading)
        type("bensin")
        compose.onNodeWithContentDescription("Lihat semua pertanyaan, 1").performScrollTo().performClick()
        waitFor(hasText("1 dari 1 menunggu"))
        compose.onNode(hasSetTextAction() and hasText("bensin")).performTextInput(" contoh")
        compose.waitForIdle()
        val typed = viewModel.draft.value!!.text
        compose.onNodeWithText("Tutup").performClick()
        waitGone(hasText("1 dari 1 menunggu"))
        compose.onNode(hasSetTextAction() and hasText(typed)).assertExists()
        assertEquals(typed, viewModel.draft.value!!.text)
    }

    @Test fun anAnswerThatWasSentIsNotShownAsSettledOnTheWeb() {
        val viewModel = shell()
        waitFor(hasText("Apa ini?") and heading)
        type("bensin contoh")
        compose.onNodeWithText("Kirim jawaban").performScrollTo().performClick()
        waitFor(hasText("Nggak ada pertanyaan") and heading)
        assertNull(viewModel.draft.value)
        tracker.settled(purpose)
        comeBack(viewModel)
        compose.waitUntil(5_000) { runBlocking { db.notificationDao().getById(purpose.id)!!.purposeQuestionId } == null }
        compose.waitForIdle()
        compose.onNode(settled).assertDoesNotExist()
    }

    @Test fun aQuestionClosedWithoutTypingLeavesQuietly() {
        val viewModel = shell()
        waitFor(hasText("Apa ini?") and heading)
        tracker.settled(purpose)
        comeBack(viewModel)
        waitFor(hasText("Nggak ada pertanyaan") and heading)
        compose.onNode(settled).assertDoesNotExist()
        compose.onNode(hasContentDescription(CHECKING)).assertDoesNotExist()
    }

    private companion object {
        const val CHECKING = "Mengecek jawaban dari web"
    }
}
