package com.alfonsusenrico.financialtracker.listener

import com.alfonsusenrico.financialtracker.listener.data.model.RawNotificationEntity
import com.google.gson.Gson
import com.google.gson.JsonArray
import com.google.gson.JsonObject
import com.google.gson.JsonParser
import okhttp3.mockwebserver.Dispatcher
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import okhttp3.mockwebserver.RecordedRequest
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit

/** A fictional tracker that knows results by event id and answers the shared request like the backend. */
class ResultsTracker {
    private val results = mutableMapOf<String, JsonObject>()
    private val unreadable = mutableSetOf<String>()

    /** The ids of every shared request, in order. */
    val asked = CopyOnWriteArrayList<List<String>>()
    val paths = CopyOnWriteArrayList<String>()

    @Volatile var status = 200
    @Volatile var delayMillis = 0L
    @Volatile var body: String? = null
    /** Runs while the request is on its way, before the answer. */
    @Volatile var meanwhile: () -> Unit = {}

    val server = MockWebServer().apply {
        dispatcher = object : Dispatcher() {
            override fun dispatch(request: RecordedRequest): MockResponse {
                paths += "${request.method} ${request.path}"
                if (request.path != PATH) return MockResponse().setResponseCode(503)
                return answer(request.body.readUtf8()).setHeadersDelay(delayMillis, TimeUnit.MILLISECONDS)
            }
        }
        start()
    }

    private fun answer(requestBody: String): MockResponse {
        val ids = JsonParser.parseString(requestBody).asJsonObject.getAsJsonArray("event_ids").map { it.asString }
        asked += ids
        meanwhile()
        body?.let { return MockResponse().setBody(it) }
        if (status != 200) return MockResponse().setResponseCode(status).setBody("""{"detail": {"code": "fictional"}}""")
        val known = ids.filter { it in results && it !in unreadable }
        return MockResponse().setBody(JsonObject().apply {
            addProperty("ok", true)
            add("results", JsonArray().apply { known.forEach { add(results[it]) } })
            add("missing", JsonArray().apply { ids.filter { it !in results && it !in unreadable }.forEach(::add) })
            add("failed", JsonArray().apply { ids.filter { it in unreadable }.forEach { add(JsonObject().apply { addProperty("event_id", it) }) } })
        }.toString())
    }

    private fun stored(row: RawNotificationEntity): JsonObject =
        JsonParser.parseString(row.resultJson ?: Gson().toJson(mapOf("event_id" to row.backendEventId, "status" to row.processingStatus)))
            .asJsonObject.apply { addProperty("payload_hash", row.payloadHash) }

    /** The tracker still holds what the phone stored. */
    fun unchanged(row: RawNotificationEntity) { results[row.backendEventId!!] = stored(row) }

    /** Recorded and answered on the web: no question any more. */
    fun settled(row: RawNotificationEntity, description: String = "Selesai di web") {
        results[row.backendEventId!!] = stored(row).apply {
            remove("question")
            remove("confirmation")
            remove("mapping_proposal")
            remove("error_code")
            addProperty("status", "recorded")
            addProperty("record_key", get("record_key")?.asString ?: "fictional:${row.id}")
            addProperty("review_status", "reviewed")
            addProperty("description", description)
            if (!has("type")) {
                addProperty("type", "income")
                addProperty("target", "BCA Contoh")
                addProperty("amount", 112_590)
                addProperty("currency", "IDR")
            }
        }
    }

    fun queued(row: RawNotificationEntity) {
        results[row.backendEventId!!] = JsonObject().apply {
            addProperty("payload_hash", row.payloadHash)
            addProperty("event_id", row.backendEventId)
            addProperty("status", "queued")
        }
    }

    fun unreadable(row: RawNotificationEntity) { unreadable += row.backendEventId!! }

    companion object {
        const val PATH = "/api/ingest/notifications/results"
    }
}
