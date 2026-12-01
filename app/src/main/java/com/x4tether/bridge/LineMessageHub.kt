package com.x4tether.bridge

import android.app.ActivityOptions
import android.app.Notification
import android.app.PendingIntent
import android.app.RemoteInput
import android.content.Context
import android.content.Intent
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import org.json.JSONArray
import org.json.JSONObject
import java.io.File
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap

/**
 * Stores incoming LINE notifications into per-room conversation threads and executes
 * direct replies via Android's `RemoteInput` PendingIntent mechanism (`https://x4local.inbox/...`).
 */
object LineMessageHub {

    const val LINE_PKG = "jp.naver.line.android"
    private const val STORE_FILE = "line_inbox_store.json"
    private const val MAX_ROOMS = 30
    private const val MAX_MSGS_PER_ROOM = 25

    @Volatile
    var listenerConnected: Boolean = false

    @Volatile
    private var appCtx: Context? = null

    private val lock = Any()
    private val rooms = LinkedHashMap<String, RoomEntry>()
    private val replyHandles = ConcurrentHashMap<String, ReplyHandle>()

    data class ReplyHandle(
        val actionIntent: PendingIntent,
        val remoteInputs: Array<RemoteInput>,
        val capturedAtMs: Long
    )

    data class MsgEntry(
        val sender: String,
        val text: String,
        val tsSec: Long,
        val timeStr: String,
        val outgoing: Boolean,
        val dedupKey: String
    )

    data class RoomEntry(
        val id: String,
        var title: String,
        var isGroup: Boolean,
        var unread: Int,
        var updatedSec: Long,
        val messages: MutableList<MsgEntry> = ArrayList()
    )

    fun init(context: Context) {
        val ctx = context.applicationContext
        if (appCtx == null) {
            synchronized(lock) {
                if (appCtx == null) {
                    appCtx = ctx
                    loadFromDiskLocked(ctx)
                }
            }
        }
    }

    fun isNotificationAccessGranted(context: Context? = appCtx): Boolean {
        val ctx = context ?: return listenerConnected
        return try {
            val flat = Settings.Secure.getString(ctx.contentResolver, "enabled_notification_listeners") ?: ""
            flat.contains(ctx.packageName)
        } catch (_: Exception) {
            listenerConnected
        }
    }

    fun onLineNotification(
        context: Context,
        roomKeyRaw: String,
        roomTitleRaw: String,
        isGroupHint: Boolean,
        parsedMsgs: List<Triple<String, String, Long>>,
        replyHandle: ReplyHandle?
    ) {
        init(context)
        val roomTitle = cleanSingleLine(roomTitleRaw).ifEmpty { "LINE" }
        val roomId = sanitizeRoomId(roomKeyRaw.ifEmpty { roomTitle })
        if (replyHandle != null) {
            replyHandles[roomId] = replyHandle
        }
        if (parsedMsgs.isEmpty()) return

        var addedCount = 0
        synchronized(lock) {
            val room = rooms.getOrPut(roomId) {
                RoomEntry(
                    id = roomId,
                    title = roomTitle,
                    isGroup = isGroupHint,
                    unread = 0,
                    updatedSec = System.currentTimeMillis() / 1000L
                )
            }
            if (roomTitle.isNotEmpty() && roomTitle != "LINE") {
                room.title = roomTitle
            }
            if (isGroupHint) {
                room.isGroup = true
            }

            for ((senderRaw, textRaw, tsMsRaw) in parsedMsgs) {
                val cleanTxt = cleanBody(textRaw)
                if (cleanTxt.isEmpty()) continue
                if (isGenericSummaryPlaceholder(cleanTxt)) continue
                val cleanSender = cleanSingleLine(senderRaw).ifEmpty { room.title }
                val tsMs = if (tsMsRaw > 1_000_000_000_000L) tsMsRaw else System.currentTimeMillis()
                val tsSec = (tsMs / 1000L).coerceAtMost(0x7FFF_FFFFL)
                // Deduplicate against recent messages in this room (MessagingStyle re-posts history)
                val bucket = tsSec / 120L
                val dKey = "$cleanSender|$cleanTxt|$bucket"
                val alreadyExists = room.messages.any { existing ->
                    existing.dedupKey == dKey ||
                        (existing.sender == cleanSender && existing.text == cleanTxt && kotlin.math.abs(existing.tsSec - tsSec) <= 180L)
                }
                if (!alreadyExists) {
                    room.messages.add(
                        MsgEntry(
                            sender = cleanSender,
                            text = cleanTxt,
                            tsSec = tsSec,
                            timeStr = formatJstTime(tsMs),
                            outgoing = false,
                            dedupKey = dKey
                        )
                    )
                    while (room.messages.size > MAX_MSGS_PER_ROOM) {
                        room.messages.removeAt(0)
                    }
                    room.unread = (room.unread + 1).coerceAtMost(99)
                    if (tsSec >= room.updatedSec) {
                        room.updatedSec = tsSec
                    }
                    addedCount++
                }
            }

            if (addedCount > 0) {
                trimRoomsLocked()
                saveToDiskLocked()
            }
        }

        if (addedCount > 0) {
            TetherBleService.appendLog(context, "LINE rx [$roomTitle]: +$addedCount msg(s)")
        }
    }

    fun extractReplyHandle(notif: Notification): ReplyHandle? {
        val allActions = ArrayList<Notification.Action>()
        notif.actions?.let { allActions.addAll(it) }
        try {
            val wearableActions = Notification.WearableExtender(notif).actions
            if (wearableActions != null) {
                allActions.addAll(wearableActions)
            }
        } catch (_: Exception) {
        }

        for (act in allActions) {
            val rInputs = act.remoteInputs
            val pIntent = act.actionIntent
            if (pIntent != null && rInputs != null && rInputs.isNotEmpty()) {
                val allowFreeForm = rInputs.any { it.allowFreeFormInput }
                if (allowFreeForm) {
                    return ReplyHandle(
                        actionIntent = pIntent,
                        remoteInputs = rInputs,
                        capturedAtMs = System.currentTimeMillis()
                    )
                }
            }
        }
        return null
    }

    // =========================================================================
    // Local BLE HTTP Endpoints (`https://x4local.inbox/...`)
    // =========================================================================

    fun executeLocalInboxUrl(
        urlStr: String,
        method: String,
        reqBody: String,
        wantZlib: Boolean
    ): HttpProxyEngine.ProxyResponse {
        return try {
            val uri = Uri.parse(urlStr)
            val path = (uri.path ?: "").lowercase(Locale.US)
            val action = (uri.getQueryParameter("action") ?: "").lowercase(Locale.US)

            val jsonBytes = when {
                path.startsWith("/line_list") || action == "line_list" -> {
                    val withBody = uri.getQueryParameter("with_body") == "1"
                    buildLineListJson(withBody)
                }
                path.startsWith("/line_thread") || action == "line_thread" -> {
                    val id = uri.getQueryParameter("id") ?: ""
                    val markRead = uri.getQueryParameter("mark_read") != "0"
                    buildLineThreadJson(id, markRead)
                }
                path.startsWith("/line_reply") || action == "line_reply" -> {
                    handleLineReply(uri, method, reqBody)
                }
                path.startsWith("/line_mark_read") || action == "line_mark_read" -> {
                    handleLineMarkRead(uri, reqBody)
                }
                else -> errorJsonBytes("Unknown inbox endpoint: $path")
            }
            wrapPayload(jsonBytes, wantZlib, "inbox")
        } catch (e: Exception) {
            val err = errorJsonBytes("${e.javaClass.simpleName}: ${e.message ?: "inbox error"}")
            wrapPayload(err, false, "inbox(err)")
        }
    }

    private fun buildLineListJson(withBody: Boolean = false): ByteArray {
        val permOk = isNotificationAccessGranted()
        val roomsArr = JSONArray()
        var unreadRooms = 0
        var unreadMsgs = 0

        synchronized(lock) {
            val sorted = rooms.values.sortedByDescending { it.updatedSec }
            for (rm in sorted.take(MAX_ROOMS)) {
                val last = rm.messages.lastOrNull()
                if (rm.unread > 0) {
                    unreadRooms++
                    unreadMsgs += rm.unread
                }
                val canReply = replyHandles.containsKey(rm.id)
                roomsArr.put(JSONObject().apply {
                    put("id", rm.id)
                    put("title", rm.title)
                    put("isGroup", rm.isGroup)
                    put("lastSender", last?.sender ?: "")
                    put("lastText", (last?.text ?: "").replace('\n', ' ').take(90))
                    put("time", last?.timeStr ?: "")
                    put("ts", rm.updatedSec)
                    put("unread", rm.unread)
                    put("msgCount", rm.messages.size)
                    put("canReply", canReply)
                    if (withBody) {
                        val msgsArr = JSONArray()
                        for (m in rm.messages) {
                            msgsArr.put(JSONObject().apply {
                                put("sender", m.sender)
                                put("text", m.text)
                                put("time", m.timeStr)
                                put("ts", m.tsSec)
                                if (m.outgoing) put("outgoing", true)
                            })
                        }
                        put("messages", msgsArr)
                    }
                })
            }
        }

        val nowStr = formatJstHmNow()
        return JSONObject().apply {
            put("ok", true)
            put("ver", "1.0")
            put("permOk", permOk)
            put("listenerConnected", listenerConnected)
            put("unreadRooms", unreadRooms)
            put("unreadMsgs", unreadMsgs)
            put("updated", nowStr)
            put("rooms", roomsArr)
        }.toString().toByteArray(Charsets.UTF_8)
    }

    private fun buildLineThreadJson(roomId: String, markRead: Boolean): ByteArray {
        if (roomId.isEmpty()) return errorJsonBytes("トークIDが指定されていません")
        synchronized(lock) {
            val rm = rooms[roomId] ?: return errorJsonBytes("該当するトーク履歴が見つかりません")
            if (markRead && rm.unread > 0) {
                rm.unread = 0
                saveToDiskLocked()
            }
            val msgsArr = JSONArray()
            for (m in rm.messages) {
                msgsArr.put(JSONObject().apply {
                    put("sender", m.sender)
                    put("text", m.text)
                    put("time", m.timeStr)
                    put("ts", m.tsSec)
                    if (m.outgoing) put("outgoing", true)
                })
            }
            return JSONObject().apply {
                put("ok", true)
                put("id", rm.id)
                put("title", rm.title)
                put("isGroup", rm.isGroup)
                put("canReply", replyHandles.containsKey(rm.id))
                put("messages", msgsArr)
            }.toString().toByteArray(Charsets.UTF_8)
        }
    }

    private fun handleLineReply(uri: Uri, method: String, reqBody: String): ByteArray {
        val ctx = appCtx ?: return errorJsonBytes("Bridge context not initialized")
        var roomId = uri.getQueryParameter("id") ?: ""
        var replyText = uri.getQueryParameter("text") ?: ""
        if (method == "POST" && reqBody.isNotBlank()) {
            try {
                val bodyObj = JSONObject(reqBody)
                if (roomId.isEmpty()) roomId = bodyObj.optString("id", "")
                if (replyText.isEmpty()) replyText = bodyObj.optString("text", "")
            } catch (_: Exception) {
            }
        }
        roomId = roomId.trim()
        replyText = replyText.trim()
        if (roomId.isEmpty() || replyText.isEmpty()) {
            return errorJsonBytes("返信先または本文が空です")
        }

        val handle = replyHandles[roomId]
            ?: return errorJsonBytes("このトークの返信アクションが期限切れです（新しい通知受信後に返信可能になります）")

        return try {
            val fillIn = Intent().apply {
                addFlags(Intent.FLAG_RECEIVER_FOREGROUND)
            }
            val results = Bundle()
            for (ri in handle.remoteInputs) {
                results.putCharSequence(ri.resultKey, replyText)
            }
            RemoteInput.addResultsToIntent(handle.remoteInputs, fillIn, results)

            if (Build.VERSION.SDK_INT >= 34) {
                val opts = ActivityOptions.makeBasic().apply {
                    setPendingIntentBackgroundActivityStartMode(
                        ActivityOptions.MODE_BACKGROUND_ACTIVITY_START_ALLOWED
                    )
                }.toBundle()
                handle.actionIntent.send(ctx, 0, fillIn, null, null, null, opts)
            } else {
                handle.actionIntent.send(ctx, 0, fillIn)
            }

            val nowMs = System.currentTimeMillis()
            val nowSec = (nowMs / 1000L).coerceAtMost(0x7FFF_FFFFL)
            val timeStr = formatJstTime(nowMs)
            var roomTitle = roomId

            synchronized(lock) {
                val rm = rooms[roomId]
                if (rm != null) {
                    roomTitle = rm.title
                    rm.unread = 0
                    rm.updatedSec = nowSec
                    rm.messages.add(
                        MsgEntry(
                            sender = "自分",
                            text = replyText,
                            tsSec = nowSec,
                            timeStr = timeStr,
                            outgoing = true,
                            dedupKey = "self|$replyText|$nowSec"
                        )
                    )
                    while (rm.messages.size > MAX_MSGS_PER_ROOM) {
                        rm.messages.removeAt(0)
                    }
                    saveToDiskLocked()
                }
            }

            TetherBleService.appendLog(ctx, "LINE reply sent -> $roomTitle")
            JSONObject().apply {
                put("ok", true)
                put("time", timeStr)
            }.toString().toByteArray(Charsets.UTF_8)
        } catch (e: PendingIntent.CanceledException) {
            replyHandles.remove(roomId)
            errorJsonBytes("LINE側の返信期限が切れました（再通知後に返信できます）")
        } catch (e: Exception) {
            errorJsonBytes("LINE返信エラー: ${e.message ?: e.javaClass.simpleName}")
        }
    }

    private fun handleLineMarkRead(uri: Uri, reqBody: String): ByteArray {
        var roomId = uri.getQueryParameter("id") ?: ""
        if (roomId.isEmpty() && reqBody.isNotBlank()) {
            try {
                roomId = JSONObject(reqBody).optString("id", "")
            } catch (_: Exception) {
            }
        }
        synchronized(lock) {
            if (roomId == "all" || roomId.isEmpty()) {
                for (rm in rooms.values) rm.unread = 0
            } else {
                rooms[roomId]?.unread = 0
            }
            saveToDiskLocked()
        }
        return JSONObject().apply { put("ok", true) }.toString().toByteArray(Charsets.UTF_8)
    }

    // =========================================================================
    // Disk Persistence & Formatting Helpers
    // =========================================================================

    private fun trimRoomsLocked() {
        if (rooms.size <= MAX_ROOMS) return
        val keepIds = rooms.values.sortedByDescending { it.updatedSec }.take(MAX_ROOMS).map { it.id }.toSet()
        val it = rooms.entries.iterator()
        while (it.hasNext()) {
            val e = it.next()
            if (!keepIds.contains(e.key)) {
                replyHandles.remove(e.key)
                it.remove()
            }
        }
    }

    private fun saveToDiskLocked() {
        val ctx = appCtx ?: return
        try {
            val arr = JSONArray()
            for (rm in rooms.values) {
                val mArr = JSONArray()
                for (m in rm.messages) {
                    mArr.put(JSONObject().apply {
                        put("s", m.sender)
                        put("t", m.text)
                        put("ts", m.tsSec)
                        put("tm", m.timeStr)
                        put("o", m.outgoing)
                        put("k", m.dedupKey)
                    })
                }
                arr.put(JSONObject().apply {
                    put("id", rm.id)
                    put("title", rm.title)
                    put("grp", rm.isGroup)
                    put("u", rm.unread)
                    put("up", rm.updatedSec)
                    put("msgs", mArr)
                })
            }
            val root = JSONObject().apply { put("rooms", arr) }
            File(ctx.filesDir, STORE_FILE).writeText(root.toString(), Charsets.UTF_8)
        } catch (_: Exception) {
        }
    }

    private fun loadFromDiskLocked(ctx: Context) {
        try {
            val f = File(ctx.filesDir, STORE_FILE)
            if (!f.exists()) return
            val root = JSONObject(f.readText(Charsets.UTF_8))
            val arr = root.optJSONArray("rooms") ?: return
            for (i in 0 until arr.length()) {
                val o = arr.optJSONObject(i) ?: continue
                val id = o.optString("id", "")
                if (id.isEmpty()) continue
                val rm = RoomEntry(
                    id = id,
                    title = o.optString("title", "LINE"),
                    isGroup = o.optBoolean("grp", false),
                    unread = o.optInt("u", 0),
                    updatedSec = o.optLong("up", 0L)
                )
                val mArr = o.optJSONArray("msgs")
                if (mArr != null) {
                    for (j in 0 until mArr.length()) {
                        val mo = mArr.optJSONObject(j) ?: continue
                        rm.messages.add(
                            MsgEntry(
                                sender = mo.optString("s", ""),
                                text = mo.optString("t", ""),
                                tsSec = mo.optLong("ts", 0L),
                                timeStr = mo.optString("tm", ""),
                                outgoing = mo.optBoolean("o", false),
                                dedupKey = mo.optString("k", "")
                            )
                        )
                    }
                }
                rooms[id] = rm
            }
        } catch (_: Exception) {
        }
    }

    private fun sanitizeRoomId(raw: String): String {
        val cleaned = raw.trim().replace(Regex("[\\r\\n\\t]+"), "_")
        return if (cleaned.length > 64) cleaned.take(64) else cleaned.ifEmpty { "line_room" }
    }

    private fun isGenericSummaryPlaceholder(txt: String): Boolean {
        return txt == "新着メッセージがあります。" ||
            txt == "新着メッセージがあります" ||
            Regex("^\\d+件のメッセージ$").matches(txt)
    }

    private fun cleanSingleLine(s: String): String {
        return s.replace(Regex("[\\r\\n\\t]+"), " ").replace(Regex("\\s{2,}"), " ").trim()
    }

    private fun cleanBody(s: String): String {
        return s.replace("\r\n", "\n").replace('\r', '\n').trim()
    }

    private fun formatJstTime(tsMs: Long): String {
        val jst = TimeZone.getTimeZone("Asia/Tokyo")
        val nowStr = SimpleDateFormat("yyyyMMdd", Locale.US).apply { timeZone = jst }.format(Date())
        val d = Date(tsMs)
        val dayStr = SimpleDateFormat("yyyyMMdd", Locale.US).apply { timeZone = jst }.format(d)
        val pat = if (dayStr == nowStr) "HH:mm" else "MM/dd HH:mm"
        return SimpleDateFormat(pat, Locale.US).apply { timeZone = jst }.format(d)
    }

    private fun formatJstHmNow(): String {
        val jst = TimeZone.getTimeZone("Asia/Tokyo")
        return SimpleDateFormat("HH:mm", Locale.US).apply { timeZone = jst }.format(Date())
    }

    private fun wrapPayload(rawBytes: ByteArray, wantZlib: Boolean, summary: String): HttpProxyEngine.ProxyResponse {
        if (wantZlib && rawBytes.size >= 140) {
            val compressed = HttpProxyEngine.compressZlib(rawBytes)
            if (compressed.size + 8 < rawBytes.size) {
                return HttpProxyEngine.ProxyResponse(
                    httpStatus = 200,
                    payload = compressed,
                    rawLength = rawBytes.size,
                    isZlib = true,
                    isError = false,
                    hostSummary = summary
                )
            }
        }
        return HttpProxyEngine.ProxyResponse(
            httpStatus = 200,
            payload = rawBytes,
            rawLength = rawBytes.size,
            isZlib = false,
            isError = false,
            hostSummary = summary
        )
    }

    private fun errorJsonBytes(msg: String): ByteArray {
        return JSONObject().apply {
            put("ok", false)
            put("error", msg)
        }.toString().toByteArray(Charsets.UTF_8)
    }
}
