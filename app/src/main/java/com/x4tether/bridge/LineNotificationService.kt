package com.x4tether.bridge

import android.app.Notification
import android.app.Person
import android.os.Build
import android.os.Bundle
import android.os.Parcelable
import android.service.notification.NotificationListenerService
import android.service.notification.StatusBarNotification

/**
 * Listens for incoming LINE (`jp.naver.line.android`) notifications on the smartphone
 * and forwards message history + `RemoteInput` reply handles into [LineMessageHub].
 */
class LineNotificationService : NotificationListenerService() {

    override fun onListenerConnected() {
        super.onListenerConnected()
        LineMessageHub.init(applicationContext)
        LineMessageHub.listenerConnected = true
        TetherBleService.appendLog(applicationContext, "LINE Notification Listener connected")
        try {
            val active = activeNotifications
            if (active != null) {
                for (sbn in active) {
                    processStatusBarNotification(sbn)
                }
            }
        } catch (_: Exception) {
        }
    }

    override fun onListenerDisconnected() {
        LineMessageHub.listenerConnected = false
        super.onListenerDisconnected()
    }

    override fun onNotificationPosted(sbn: StatusBarNotification?) {
        if (sbn != null) {
            processStatusBarNotification(sbn)
        }
    }

    override fun onNotificationRemoved(sbn: StatusBarNotification?) {
        // Intentionally preserve captured messages & RemoteInput handle so X4 Pro can still view & reply!
    }

    private fun processStatusBarNotification(sbn: StatusBarNotification) {
        if (sbn.packageName != LineMessageHub.LINE_PKG) return
        val notif = sbn.notification ?: return
        if ((notif.flags and Notification.FLAG_ONGOING_EVENT) != 0) return

        val isSummary = (notif.flags and Notification.FLAG_GROUP_SUMMARY) != 0
        val extras = notif.extras ?: Bundle()

        val convTitle = extras.getCharSequence(Notification.EXTRA_CONVERSATION_TITLE)?.toString()?.trim() ?: ""
        val subText = extras.getCharSequence(Notification.EXTRA_SUB_TEXT)?.toString()?.trim() ?: ""
        val title = extras.getCharSequence(Notification.EXTRA_TITLE)?.toString()?.trim() ?: ""
        val bigText = extras.getCharSequence(Notification.EXTRA_BIG_TEXT)?.toString()?.trim() ?: ""
        val text = extras.getCharSequence(Notification.EXTRA_TEXT)?.toString()?.trim() ?: ""

        val parsedMsgs = extractMessagingStyleEntries(extras, sbn.postTime)
        if (parsedMsgs.isEmpty()) {
            if (isSummary) return
            val body = bigText.ifEmpty { text }
            if (body.isNotEmpty()) {
                val sender = title.ifEmpty { convTitle }.ifEmpty { "LINE" }
                parsedMsgs.add(Triple(sender, body, sbn.postTime))
            }
        }

        if (parsedMsgs.isEmpty()) return

        val roomTitle = when {
            convTitle.isNotEmpty() -> convTitle
            subText.isNotEmpty() && subText != "LINE" -> subText
            title.isNotEmpty() -> title
            else -> parsedMsgs.last().first
        }
        val isGroup = convTitle.isNotEmpty() && convTitle != parsedMsgs.last().first
        val roomKey = (sbn.tag ?: "").trim().ifEmpty { roomTitle }
        val replyHandle = LineMessageHub.extractReplyHandle(notif)

        LineMessageHub.onLineNotification(
            context = applicationContext,
            roomKeyRaw = roomKey,
            roomTitleRaw = roomTitle,
            isGroupHint = isGroup,
            parsedMsgs = parsedMsgs,
            replyHandle = replyHandle
        )
    }

    @Suppress("DEPRECATION")
    private fun extractMessagingStyleEntries(extras: Bundle, fallbackTsMs: Long): MutableList<Triple<String, String, Long>> {
        val out = ArrayList<Triple<String, String, Long>>()
        val rawArr: Array<Parcelable>? = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            extras.getParcelableArray(Notification.EXTRA_MESSAGES, Parcelable::class.java)
        } else {
            extras.getParcelableArray(Notification.EXTRA_MESSAGES)
        }
        if (rawArr == null || rawArr.isEmpty()) return out

        for (item in rawArr) {
            val b = item as? Bundle ?: continue
            val msgTxt = b.getCharSequence("text")?.toString()?.trim() ?: ""
            if (msgTxt.isEmpty()) continue

            var sender = b.getCharSequence("sender")?.toString()?.trim() ?: ""
            if (sender.isEmpty()) {
                val person: Person? = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    b.getParcelable("sender_person", Person::class.java)
                } else {
                    b.getParcelable("sender_person") as? Person
                }
                sender = person?.name?.toString()?.trim() ?: ""
            }
            val msgTs = b.getLong("time", fallbackTsMs)
            out.add(Triple(sender, msgTxt, if (msgTs > 0L) msgTs else fallbackTsMs))
        }
        return out
    }
}
