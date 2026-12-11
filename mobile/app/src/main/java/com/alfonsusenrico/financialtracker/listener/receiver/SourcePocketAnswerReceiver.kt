package com.alfonsusenrico.financialtracker.listener.receiver

import android.app.KeyguardManager
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.net.Uri
import com.alfonsusenrico.financialtracker.listener.data.db.AppDatabase
import com.alfonsusenrico.financialtracker.listener.data.sync.AnswerAttempts
import com.alfonsusenrico.financialtracker.listener.data.sync.NotificationAnswer
import com.alfonsusenrico.financialtracker.listener.data.sync.SourcePocketReplies
import com.alfonsusenrico.financialtracker.listener.data.sync.validUuid
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch

class SourcePocketAnswerReceiver : BroadcastReceiver() {
    companion object {
        const val ACTION_ANSWER = "com.alfonsusenrico.financialtracker.listener.ANSWER_SOURCE_POCKET"
        private val MESSAGES = NotificationAnswer.Messages(
            locked = "Buka kunci lalu pilih lagi.",
            notSaved = "Pilihan belum tersimpan. Coba lagi atau pilih di aplikasi."
        )

        /** One distinct intent per action: the data URI names the question and the chosen pocket. */
        fun intent(context: Context, row: Long, event: String, question: String, pairing: String, accountId: String) =
            Intent(context, SourcePocketAnswerReceiver::class.java).apply {
                action = ACTION_ANSWER
                data = Uri.Builder().scheme("cft").authority("source-pocket-answer")
                    .appendPath(event).appendPath(question).appendPath(pairing).appendPath(accountId).build()
                putExtra("row_id", row)
            }
    }

    private class Answer(val rowId: Long, val event: String, val question: String, val pairing: String, val accountId: String)

    private fun parse(intent: Intent): Answer? {
        if (intent.data?.scheme != "cft" || intent.data?.authority != "source-pocket-answer") return null
        val parts = intent.data?.pathSegments ?: return null
        if (parts.size != 4 || parts.any { !validUuid(it) }) return null
        val rowId = intent.getLongExtra("row_id", -1)
        if (rowId < 1) return null
        return Answer(rowId, parts[0], parts[1], parts[2], parts[3])
    }

    override fun onReceive(context: Context, intent: Intent) {
        if (intent.action != ACTION_ANSWER) return
        val app = context.applicationContext
        val answer = parse(intent)
        val locked = context.getSystemService(KeyguardManager::class.java).isDeviceLocked
        val pending = goAsync()
        CoroutineScope(SupervisorJob() + Dispatchers.IO).launch {
            try {
                handle(app, answer, locked)
            } finally {
                pending.finish()
            }
        }
    }

    private suspend fun handle(app: Context, answer: Answer?, locked: Boolean) {
        val db = AppDatabase.getDatabase(app)
        if (answer == null) {
            AnswerAttempts.record(db, AnswerAttempts.NOTIFICATION, AnswerAttempts.SOURCE_POCKET, null, null, null, AnswerAttempts.MALFORMED)
            return
        }
        val replies = SourcePocketReplies(app, db)
        NotificationAnswer(db, AnswerAttempts.SOURCE_POCKET, answer.rowId, answer.event, answer.question, MESSAGES).run(
            locked = locked,
            missingInput = false,
            store = {
                replies.enqueue(
                    answer.rowId, answer.question, answer.accountId,
                    expectedEvent = answer.event, expectedPairing = answer.pairing
                )
            },
            offerAgain = { problem -> replies.offerAgain(answer.rowId, problem) }
        )
    }
}
