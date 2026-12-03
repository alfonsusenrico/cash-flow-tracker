package com.alfonsusenrico.financialtracker.listener

import android.app.Notification
import android.app.NotificationManager
import android.content.Context
import android.util.Log
import androidx.test.core.app.ApplicationProvider
import androidx.test.ext.junit.runners.AndroidJUnit4
import androidx.work.Configuration
import androidx.work.WorkInfo
import androidx.work.WorkManager
import androidx.work.testing.SynchronousExecutor
import androidx.work.testing.WorkManagerTestInitHelper
import com.alfonsusenrico.financialtracker.listener.data.health.HealthReports
import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.alfonsusenrico.financialtracker.listener.data.network.model.AccountChoice
import com.alfonsusenrico.financialtracker.listener.data.network.model.ConfirmationQuestion
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationSyncWorker
import com.alfonsusenrico.financialtracker.listener.data.sync.SyncScheduler
import com.alfonsusenrico.financialtracker.listener.service.ForegroundState
import com.alfonsusenrico.financialtracker.listener.service.MappingConfirmationNotifier
import com.alfonsusenrico.financialtracker.listener.service.SenderConfirmationNotifier
import com.alfonsusenrico.financialtracker.listener.service.TransactionNotifier
import org.junit.After
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Before
import org.junit.Test
import org.junit.runner.RunWith
import org.robolectric.Shadows.shadowOf
import org.robolectric.annotation.Config
import java.util.concurrent.TimeUnit

@RunWith(AndroidJUnit4::class)
@Config(sdk = [34], application = TestApplication::class)
class CompanionAlertsAndWakeupsTest {

    private val context = ApplicationProvider.getApplicationContext<Context>()
    private val notificationManager = context.getSystemService(NotificationManager::class.java)
    private lateinit var workManager: WorkManager

    @Before fun setUp() {
        ForegroundState.setForeground(false)
        shadowOf(notificationManager).setNotificationsEnabled(true)
        shadowOf(ApplicationProvider.getApplicationContext<android.app.Application>())
            .grantPermissions(android.Manifest.permission.POST_NOTIFICATIONS)
        WorkManagerTestInitHelper.initializeTestWorkManager(
            context,
            Configuration.Builder().setMinimumLoggingLevel(Log.DEBUG).setExecutor(SynchronousExecutor()).build()
        )
        workManager = WorkManager.getInstance(context)
    }

    @After fun tearDown() {
        ForegroundState.setForeground(false)
        notificationManager.cancelAll()
        workManager.cancelAllWork().result.get()
    }

    private fun recorded(
        type: String = "expense",
        amount: Long = 50_000,
        source: String? = "BCA Contoh",
        target: String? = null,
        description: String? = "Kopi Contoh",
        category: String? = "Makan",
        recordKey: String = "notification:00000000-0000-4000-8000-000000009501"
    ) = IngestResultItem(
        payloadHash = "fictional-hash",
        eventId = "00000000-0000-4000-8000-000000009501",
        status = "recorded",
        recordKey = recordKey,
        type = type,
        amount = amount,
        currency = "IDR",
        source = source,
        target = target,
        description = description,
        category = category
    )

    @Test fun recordedAlertUsesIndonesianCopyAndDeepLinksToRowDetail() {
        val posted = TransactionNotifier.notifyRecorded(context, recorded(), rowId = 42L)
        assertTrue(posted)
        val notification = shadowOf(notificationManager).allNotifications.single()
        assertEquals("Pengeluaran tercatat • Rp 50.000", notification.extras.getString(Notification.EXTRA_TITLE))
        assertEquals("BCA Contoh • Kopi Contoh [Makan]", notification.extras.getString(Notification.EXTRA_TEXT))
        val channel = notificationManager.getNotificationChannel(TransactionNotifier.CHANNEL_ID)
        assertEquals("Notifikasi Transaksi", channel.name)
        val intent = shadowOf(notification.contentIntent).savedIntent
        assertEquals(42L, intent.getLongExtra(MappingConfirmationNotifier.EXTRA_ROW_ID, -1L))
        assertTrue(intent.dataString!!.startsWith("cft://recorded/42/"))
        assertFalse(notification.flags and Notification.FLAG_LOCAL_ONLY != 0)
    }

    @Test fun bodyFormattingNeverPrintsNullAcrossTransactionTypes() {
        val incomeMissingDesc = recorded(type = "income", source = null, target = "BCA Contoh", description = null)
        assertEquals("Pemasukan tercatat • Rp 50.000", TransactionNotifier.formatTitle(incomeMissingDesc))
        assertEquals("BCA Contoh", TransactionNotifier.formatBody(incomeMissingDesc))
        assertFalse(TransactionNotifier.formatBody(incomeMissingDesc).contains("null"))

        val movement = recorded(type = "internal_movement", source = "Jago · Utama", target = "BCA · ATM", description = "Pindah")
        assertEquals("Pindah saldo tercatat • Rp 50.000", TransactionNotifier.formatTitle(movement))
        assertEquals("Jago · Utama ➔ BCA · ATM", TransactionNotifier.formatBody(movement))

        val investment = recorded(type = "investment", source = "RDN Contoh", target = "Saham Contoh", description = null)
        assertEquals("Investasi tercatat • Rp 50.000", TransactionNotifier.formatTitle(investment))
        assertEquals("RDN Contoh ➔ Saham Contoh", TransactionNotifier.formatBody(investment))
    }

    @Test fun foregroundActivitySilencesCompanionAlertsAndQuestions() {
        ForegroundState.setForeground(false)
        assertTrue(TransactionNotifier.notifyRecorded(context, recorded(), rowId = 7L))
        val bgAlert = shadowOf(notificationManager).allNotifications.single()
        assertEquals(Notification.GROUP_ALERT_ALL, bgAlert.groupAlertBehavior)

        notificationManager.cancelAll()
        ForegroundState.setForeground(true)
        assertTrue(TransactionNotifier.notifyRecorded(context, recorded(), rowId = 7L))
        val fgAlert = shadowOf(notificationManager).allNotifications.single()
        assertEquals(Notification.GROUP_ALERT_SUMMARY, fgAlert.groupAlertBehavior)

        notificationManager.cancelAll()
        val row = RawNotificationEntity(
            id = 9L, deviceId = "fictional", packageName = "com.bca", appLabel = "BCA",
            postTime = 1_000L, title = "Pemasukan", payloadHash = "fictional-sender", pairingContext = "p"
        )
        val senderItem = IngestResultItem(
            payloadHash = "fictional-sender",
            eventId = "00000000-0000-4000-8000-000000009502",
            status = "needs_confirmation",
            confirmation = ConfirmationQuestion(
                type = "sender",
                questionId = "00000000-0000-4000-8000-000000009503",
                maskedSender = "AN**RA**",
                institution = "bca",
                receivingAccount = AccountChoice("00000000-0000-4000-8000-000000009504", "BCA Contoh"),
                amount = 100_000,
                currency = "IDR"
            )
        )
        assertTrue(SenderConfirmationNotifier.post(context, row, senderItem))
        val questionNotif = shadowOf(notificationManager).allNotifications.single()
        assertNotNull(questionNotif)
        assertEquals(Notification.GROUP_ALERT_SUMMARY, questionNotif.groupAlertBehavior)
    }

    @Test fun periodicHealthAndSyncScheduleHourlyAndUpdateOlderIntervals() {
        HealthReports.schedulePeriodic(context, intervalMinutes = 15)
        SyncScheduler.schedulePeriodicSync(context, intervalMinutes = 15)
        val oldHealth = workManager.getWorkInfosForUniqueWork(HealthReports.PERIODIC_WORK).get().single()
        val oldSync = workManager.getWorkInfosForUniqueWork(NotificationSyncWorker.WORK_NAME).get().single()
        assertEquals(TimeUnit.MINUTES.toMillis(15), oldHealth.periodicityInfo?.repeatIntervalMillis)
        assertEquals(TimeUnit.MINUTES.toMillis(15), oldSync.periodicityInfo?.repeatIntervalMillis)

        HealthReports.schedulePeriodic(context)
        SyncScheduler.schedulePeriodicSync(context)
        val newHealth = workManager.getWorkInfosForUniqueWork(HealthReports.PERIODIC_WORK).get().single { it.state != WorkInfo.State.CANCELLED }
        val newSync = workManager.getWorkInfosForUniqueWork(NotificationSyncWorker.WORK_NAME).get().single { it.state != WorkInfo.State.CANCELLED }
        assertEquals(TimeUnit.MINUTES.toMillis(60), newHealth.periodicityInfo?.repeatIntervalMillis)
        assertEquals(TimeUnit.MINUTES.toMillis(60), newSync.periodicityInfo?.repeatIntervalMillis)
    }
}
