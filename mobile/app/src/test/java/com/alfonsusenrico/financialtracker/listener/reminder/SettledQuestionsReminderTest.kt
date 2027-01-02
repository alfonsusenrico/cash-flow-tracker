package com.alfonsusenrico.financialtracker.listener.reminder

import android.Manifest
import android.app.Application
import android.app.Notification
import android.app.NotificationManager
import android.content.Context
import android.util.Log
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.work.Configuration
import androidx.work.Data
import androidx.work.ListenableWorker
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.TestListenableWorkerBuilder
import androidx.work.testing.WorkManagerTestInitHelper
import com.alfonsusenrico.financialtracker.listener.ResultsTracker
import com.alfonsusenrico.financialtracker.listener.TestApplication
import com.alfonsusenrico.financialtracker.listener.TestEndpoint
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.health.HealthReportWorker
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.prefs.AppPreferences
import com.alfonsusenrico.financialtracker.listener.data.reminder.EveningReminderNotifier
import com.alfonsusenrico.financialtracker.listener.data.reminder.EveningReminderWorker
import com.alfonsusenrico.financialtracker.listener.ui.UiFixtures
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config

/** The evening reminder and the hourly work ask the tracker before they count, against a fictional tracker. */
@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class SettledQuestionsReminderTest {
    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val manager = context.getSystemService(NotificationManager::class.java)
    private val tracker = ResultsTracker()
    private lateinit var db: AppDatabase
    private lateinit var rows: List<RawNotificationEntity>

    @Before fun open() = runBlocking {
        WorkManagerTestInitHelper.initializeTestWorkManager(
            context, Configuration.Builder().setMinimumLoggingLevel(Log.DEBUG).setExecutor(SynchronousExecutor()).build()
        )
        shadowOf(context as Application).grantPermissions(Manifest.permission.POST_NOTIFICATIONS)
        AppPreferences(context).apply {
            TestEndpoint.set(context, tracker.server.url("/").toString())
            apiKey = "fictional-reminder-key"
        }
        val pairing = AppPreferences(context).pairingContext
        // The workers open the app's database, so the test uses it too and starts from empty tables.
        db = AppDatabase.getDatabase(context)
        withContext(Dispatchers.IO) { db.clearAllTables() }
        rows = listOf(UiFixtures.purpose(), UiFixtures.shopPurpose(), UiFixtures.purchase()).map { row ->
            db.notificationDao().getById(db.notificationDao().insertOrIgnore(row.copy(pairingContext = pairing)))!!
        }
        assertEquals(3, EveningReminderWorker.lightQuestionCount(db))
        rows.forEach(tracker::unchanged)
    }

    @After fun close() {
        tracker.server.shutdown()
        AppPreferences(context).apiKey = ""
        EveningReminderNotifier.cancel(context)
    }

    private suspend fun remind() =
        assertEquals(ListenableWorker.Result.success(), TestListenableWorkerBuilder<EveningReminderWorker>(context).build().doWork())

    private fun reminder(): String? = shadowOf(manager).allNotifications
        .singleOrNull { it.channelId == EveningReminderNotifier.CHANNEL_ID }?.extras?.getString(Notification.EXTRA_TITLE)

    @Test fun everythingSettledOnTheWebPostsNoReminder() = runBlocking {
        rows.forEach { tracker.settled(it) }
        remind()
        assertNull(reminder())
        assertEquals(1, tracker.asked.size)
    }

    @Test fun onlyTheOneStillOpenIsCounted() = runBlocking {
        rows.take(2).forEach { tracker.settled(it) }
        remind()
        assertEquals(EveningReminderNotifier.title(1), reminder())
    }

    @Test fun offlineTheStoredQuestionsAreCounted() = runBlocking {
        tracker.server.shutdown()
        remind()
        assertEquals(EveningReminderNotifier.title(3), reminder())
    }

    /** The test clock skips the wait, so an answer that is still on its way counts as too late. */
    @Test fun aTrackerThatTakesTooLongIsNotWaitedFor() = runTest {
        rows.forEach { tracker.settled(it) }
        tracker.delayMillis = 2_000
        remind()
        assertTrue(testScheduler.currentTime >= EveningReminderWorker.CHECK_WAIT_MILLIS)
        assertEquals(EveningReminderNotifier.title(3), reminder())
    }

    @Test fun withTheReminderOffNothingIsAsked() = runBlocking {
        AppPreferences(context).isEveningReminderEnabled = false
        try {
            remind()
        } finally {
            AppPreferences(context).isEveningReminderEnabled = true
        }
        assertTrue(tracker.asked.isEmpty())
        assertNull(reminder())
    }

    @Test fun theHourlyWorkChecksOpenItemsAndOtherHealthReportsDoNot() = runBlocking {
        rows.forEach { tracker.settled(it) }
        suspend fun report(periodic: Boolean) = TestListenableWorkerBuilder<HealthReportWorker>(context)
            .setInputData(Data.Builder().putBoolean(HealthReportWorker.PERIODIC, periodic).build()).build().doWork()
        report(periodic = false)
        assertTrue(tracker.asked.isEmpty())
        report(periodic = true)
        assertEquals(1, tracker.asked.size)
        assertEquals(0, EveningReminderWorker.lightQuestionCount(db))
    }

    @Test fun aRefusedKeyIsNotTriedEveryHour() = runBlocking {
        AppPreferences(context).markHealthRevoked()
        TestListenableWorkerBuilder<HealthReportWorker>(context)
            .setInputData(Data.Builder().putBoolean(HealthReportWorker.PERIODIC, true).build()).build().doWork()
        assertTrue(tracker.asked.isEmpty())
    }
}
