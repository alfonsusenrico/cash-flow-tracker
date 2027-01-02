package com.alfonsusenrico.financialtracker.listener.service

import android.Manifest
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.graphics.BitmapFactory
import android.net.Uri
import android.os.Build
import androidx.core.app.NotificationCompat
import com.alfonsusenrico.financialtracker.listener.MainActivity
import com.alfonsusenrico.financialtracker.listener.R
import com.alfonsusenrico.financialtracker.listener.data.network.model.IngestResultItem
import com.alfonsusenrico.financialtracker.listener.data.sync.completeRecordedResult
import java.text.NumberFormat
import java.util.Locale

object TransactionNotifier {
    const val CHANNEL_ID = "transaction_alerts"

    internal fun formatTitle(item: IngestResultItem): String {
        val formattedAmount = NumberFormat.getIntegerInstance(Locale("id", "ID")).format(item.amount!!)
        return when (item.type?.lowercase()) {
            "income" -> "Pemasukan tercatat • Rp $formattedAmount"
            "internal_movement", "transfer" -> "Pindah saldo tercatat • Rp $formattedAmount"
            "investment" -> "Investasi tercatat • Rp $formattedAmount"
            else -> "Pengeluaran tercatat • Rp $formattedAmount"
        }
    }

    internal fun formatBody(item: IngestResultItem): String {
        val source = item.source?.trim()?.takeIf { it.isNotEmpty() }
        val target = item.target?.trim()?.takeIf { it.isNotEmpty() }
        val description = item.description?.trim()?.takeIf { it.isNotEmpty() }
        val category = item.category?.trim()?.takeIf { it.isNotEmpty() }
        return when (item.type?.lowercase()) {
            "internal_movement", "transfer" -> when {
                source != null && target != null -> "$source ➔ $target"
                description != null -> description
                else -> listOfNotNull(source, target).joinToString(" ➔ ")
            }
            "income" -> listOfNotNull(target, description).joinToString(" • ")
            "investment" -> {
                val route = listOfNotNull(source ?: "Portofolio", target).joinToString(" ➔ ")
                listOfNotNull(route, description).joinToString(" • ")
            }
            else -> {
                val main = listOfNotNull(source, description ?: "Pengeluaran").joinToString(" • ")
                if (category != null) "$main [$category]" else main
            }
        }
    }

    /** [manager] with the alert channel in place, or null when the owner turned the channel or the app's alerts off. */
    fun usableManager(manager: NotificationManager): NotificationManager? {
        if (manager.getNotificationChannel(CHANNEL_ID) == null) {
            val channel = NotificationChannel(
                CHANNEL_ID,
                "Notifikasi Transaksi",
                NotificationManager.IMPORTANCE_DEFAULT
            ).apply {
                description = "Menampilkan konfirmasi saat transaksi baru tercatat"
                lockscreenVisibility = NotificationCompat.VISIBILITY_PRIVATE
            }
            manager.createNotificationChannel(channel)
        }
        return manager.takeIf {
            it.areNotificationsEnabled() &&
                it.getNotificationChannel(CHANNEL_ID)?.importance != NotificationManager.IMPORTANCE_NONE
        }
    }

    fun notifyRecorded(
        context: Context,
        item: IngestResultItem,
        activeOnly: Boolean = false,
        rowId: Long? = null
    ): Boolean {
        if (!completeRecordedResult(item)) return false
        if (Build.VERSION.SDK_INT >= 33 &&
            context.checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) return false
        return try {
            val manager = context.getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
            if (usableManager(manager) == null) return false

            val title = formatTitle(item)
            val body = formatBody(item)

            val intent = Intent(context, MainActivity::class.java).apply {
                flags = Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TOP
                if (rowId != null && rowId >= 0) {
                    data = Uri.parse("cft://recorded/$rowId/${Uri.encode(item.recordKey)}")
                    putExtra(MappingConfirmationNotifier.EXTRA_ROW_ID, rowId)
                }
            }
            val notifId = item.recordKey!!.hashCode() and 0x7FFFFFFF
            if (activeOnly && manager.activeNotifications.none { it.tag == item.recordKey && it.id == notifId }) {
                return false
            }
            val pendingIntent = PendingIntent.getActivity(
                context,
                notifId,
                intent,
                PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
            )

            val appIconBitmap = BitmapFactory.decodeResource(context.resources, R.mipmap.ic_launcher)
            val notification = NotificationCompat.Builder(context, CHANNEL_ID)
                .setVisibility(NotificationCompat.VISIBILITY_PRIVATE)
                .setPublicVersion(
                    NotificationCompat.Builder(context, CHANNEL_ID)
                        .setSmallIcon(R.drawable.ic_notification)
                        .setContentTitle("Transaksi baru tercatat")
                        .build()
                )
                .setContentTitle(title)
                .setContentText(body)
                .setSmallIcon(R.drawable.ic_notification)
                .setLargeIcon(appIconBitmap)
                .setContentIntent(pendingIntent)
                .setAutoCancel(true)
                .setOnlyAlertOnce(true)
                .setSilent(activeOnly || ForegroundState.isForeground())
                .build()

            manager.notify(item.recordKey, notifId, notification)
            true
        } catch (_: RuntimeException) {
            false
        }
    }
}
