package com.x4tether.bridge

import android.net.Uri
import android.util.Base64
import org.json.JSONArray
import org.json.JSONObject
import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.net.HttpURLConnection
import java.net.InetSocketAddress
import java.net.URL
import java.security.SecureRandom
import java.text.SimpleDateFormat
import java.util.Calendar
import java.util.Date
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.Callable
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.zip.GZIPInputStream
import javax.net.ssl.SNIHostName
import javax.net.ssl.SNIServerName
import javax.net.ssl.SSLSocket
import javax.net.ssl.SSLSocketFactory
import kotlin.math.abs
import kotlin.math.pow
import kotlin.math.roundToInt

/**
 * Real-time Hybrid Market Data Engine (v2.2.1) running directly on the smartphone.
 *
 * Sources combined in parallel:
 *  1. 24h Index CFDs & FX (tick-by-tick)  -> TradingView Live WebSocket (wss://data.tradingview.com)
 *                                            with warm 3-min streaming session + REST /global/scan fallback
 *  2. Japanese TSE equities & Nikkei Spot -> Yahoo! Finance Japan (finance.yahoo.co.jp, 0-min real-time)
 *  3. Crypto 24/7 Spot                    -> Coinbase Exchange real-time stats API
 *  4. 1-minute intraday & US Pre/Post     -> Yahoo Finance v8 chart API (interval=1m, includePrePost=true)
 */
object StockQuoteEngine {

    private const val ENGINE_VER = "2.2.1-rt"
    private const val MICRO_CACHE_MS = 800L
    private const val WS_IDLE_TIMEOUT_MS = 180_000L
    private const val UA_BROWSER =
        "Mozilla/5.0 (Linux; Android 15; Pixel) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"

    private val workerPool = Executors.newFixedThreadPool(6)
    private val microCache = ConcurrentHashMap<String, CachedPayload>()

    private data class CachedPayload(val tsMs: Long, val jsonBytes: ByteArray)

    private data class SymbolSpec(
        val id: String,
        val tv: List<String>,
        val cfdTv: List<String> = emptyList(),
        val yf: String?,
        val yfAlt: String? = null,
        val yjCode: String? = null,
        val spotYjCode: String? = null,
        val spotTv: String? = null,
        val spotYf: String? = null,
        val cbProduct: String? = null,
        val isUsEquity: Boolean = false,
        val name: String = "",
        val cur: String = "USD"
    )

    private data class QuoteTick(
        val name: String,
        val price: Double,
        val chg: Double,
        val pct: Double,
        val prevClose: Double? = null,
        val cur: String = "",
        val src: String = "RT",
        val sess: String = "",
        val marketSession: String = "",
        val regPrice: Double? = null,
        val extDiff: Double? = null,
        val extPct: Double? = null,
        val prePrice: Double? = null,
        val preChg: Double? = null,
        val prePct: Double? = null,
        val preTime: Long = 0L,
        val postPrice: Double? = null,
        val postChg: Double? = null,
        val postPct: Double? = null,
        val postTime: Long = 0L,
        val regTime: Long = 0L
    )

    private data class ChartResult(
        val name: String,
        val price: Double?,
        val prevClose: Double?,
        val chg: Double,
        val pct: Double,
        val cur: String,
        val pts: List<Double>,
        val prePrice: Double? = null,
        val preChg: Double? = null,
        val prePct: Double? = null,
        val preTime: Long = 0L,
        val postPrice: Double? = null,
        val postChg: Double? = null,
        val postPct: Double? = null,
        val postTime: Long = 0L,
        val regTime: Long = 0L
    )

    /**
     * Persistent-while-active TradingView Live WebSocket client (`wss://data.tradingview.com/socket.io/websocket`).
     * Streams sub-second `qsd` ticks (`lp`, `ch`, `chp`) and sleeps automatically after 3 minutes of inactivity.
     */
    private object TvRealtimeHub {
        private data class TvSymState(
            val price: Double?,
            val chg: Double?,
            val pct: Double?,
            val prevClose: Double?,
            val rtc: Double?,
            val rch: Double?,
            val rchp: Double?,
            val rtcTime: Long,
            val lpTime: Long,
            val name: String,
            val cur: String,
            val currentSession: String,
            val updateMode: String,
            val updatedAtMs: Long
        )

        private val lock = Object()
        private val wsRng = SecureRandom()
        private val states = ConcurrentHashMap<String, TvSymState>()
        private val subscribed = ConcurrentHashMap.newKeySet<String>()
        private val lastDemandMs = AtomicLong(0L)

        @Volatile
        private var connected: Boolean = false

        @Volatile
        private var connecting: Boolean = false

        @Volatile
        private var activeOut: OutputStream? = null

        @Volatile
        private var activeSock: SSLSocket? = null

        @Volatile
        private var quoteSessionId: String = ""

        fun queryQuotes(
            tickers: Set<String>,
            primaryGroups: List<List<String>>,
            maxWaitMs: Long,
            isCancelled: () -> Boolean
        ): Map<String, QuoteTick> {
            if (tickers.isEmpty()) return emptyMap()
            val normalized = LinkedHashSet<String>()
            for (t in tickers) {
                val u = t.trim().uppercase(Locale.US)
                if (u.isNotEmpty()) normalized.add(u)
            }
            if (normalized.isEmpty()) return emptyMap()

            lastDemandMs.set(System.currentTimeMillis())
            ensureConnectedAndSubscribed(normalized)

            val deadline = System.currentTimeMillis() + maxWaitMs
            synchronized(lock) {
                while (!isCancelled()) {
                    val remain = deadline - System.currentTimeMillis()
                    if (remain <= 0L) break
                    if (connected && allGroupsSatisfied(primaryGroups)) break
                    try {
                        lock.wait(remain.coerceAtMost(80L))
                    } catch (_: InterruptedException) {
                        break
                    }
                }
            }

            // Second-chance subscribe if handshake completed while we were waiting
            subscribeMissingIfConnected(normalized)
            synchronized(lock) {
                while (!isCancelled()) {
                    val remain = deadline - System.currentTimeMillis()
                    if (remain <= 0L) break
                    if (allGroupsSatisfied(primaryGroups)) break
                    try {
                        lock.wait(remain.coerceAtMost(80L))
                    } catch (_: InterruptedException) {
                        break
                    }
                }
            }

            val result = HashMap<String, QuoteTick>()
            for (sym in normalized) {
                val st = states[sym] ?: continue
                val p = st.price ?: continue
                if (!p.isFinite() || p <= 0.0) continue
                val prev = st.prevClose
                val chgVal = st.chg ?: (if (prev != null) p - prev else 0.0)
                val pctVal = st.pct ?: (if (prev != null && prev != 0.0) (chgVal / prev) * 100.0 else 0.0)
                val srcLbl = classifyTvSource(sym, st.updateMode)
                val delayed = st.updateMode.contains("delayed", ignoreCase = true)
                val sessLower = st.currentSession.lowercase(Locale.US)
                val hasRtc = st.rtc != null && st.rtc.isFinite() && st.rtc > 0.0
                val isPre = hasRtc && sessLower.contains("pre")
                val isPost = hasRtc && !isPre && (sessLower.contains("post") || st.rtcTime > st.lpTime)
                val extDiff = if (hasRtc) (st.rch ?: (st.rtc!! - p)) else null
                val extPct = if (hasRtc) (st.rchp ?: (if (p != 0.0) (extDiff!! / p) * 100.0 else 0.0)) else null
                val effExtTime = if (st.rtcTime > 0L) st.rtcTime else (st.updatedAtMs / 1000L)
                result[sym] = QuoteTick(
                    name = st.name.ifEmpty { sym },
                    price = p,
                    chg = chgVal,
                    pct = pctVal,
                    prevClose = prev ?: (p - chgVal),
                    cur = st.cur,
                    src = srcLbl,
                    sess = if (delayed) "" else "RT",
                    marketSession = st.currentSession,
                    prePrice = if (isPre) st.rtc else null,
                    preChg = if (isPre) extDiff else null,
                    prePct = if (isPre) extPct else null,
                    preTime = if (isPre) effExtTime else 0L,
                    postPrice = if (isPost) st.rtc else null,
                    postChg = if (isPost) extDiff else null,
                    postPct = if (isPost) extPct else null,
                    postTime = if (isPost) effExtTime else 0L,
                    regTime = st.lpTime
                )
            }
            return result
        }

        private fun allGroupsSatisfied(groups: List<List<String>>): Boolean {
            if (groups.isEmpty()) return false
            for (grp in groups) {
                if (grp.isEmpty()) continue
                var anyReady = false
                for (cand in grp) {
                    val st = states[cand.uppercase(Locale.US)]
                    if (st != null && st.price != null && st.price.isFinite()) {
                        anyReady = true
                        break
                    }
                }
                if (!anyReady) return false
            }
            return true
        }

        private fun ensureConnectedAndSubscribed(tickers: Set<String>) {
            var startThread = false
            synchronized(lock) {
                if (!connected && !connecting) {
                    connecting = true
                    startThread = true
                }
            }
            if (startThread) {
                val initialCopy = LinkedHashSet(tickers)
                Thread({ runWsLoop(initialCopy) }, "x4-tv-ws").apply {
                    isDaemon = true
                    start()
                }
            } else {
                subscribeMissingIfConnected(tickers)
            }
        }

        private fun subscribeMissingIfConnected(tickers: Set<String>) {
            val out = activeOut ?: return
            val qs = quoteSessionId
            if (!connected || qs.isEmpty()) return
            val toAdd = ArrayList<String>()
            for (t in tickers) {
                if (subscribed.add(t)) {
                    toAdd.add(t)
                }
            }
            if (toAdd.isEmpty()) return
            try {
                for (sym in toAdd) {
                    val msg = JSONObject()
                        .put("m", "quote_add_symbols")
                        .put("p", JSONArray(listOf(qs, sym)))
                        .toString()
                    sendTvPacket(out, msg)
                }
            } catch (_: Exception) {
                subscribed.removeAll(toAdd.toSet())
            }
        }

        private fun runWsLoop(initialTickers: Set<String>) {
            val host = "data.tradingview.com"
            val path = "/socket.io/websocket?from=chart%2F"
            var sock: SSLSocket? = null
            try {
                val factory = SSLSocketFactory.getDefault() as SSLSocketFactory
                val created = factory.createSocket() as SSLSocket
                sock = created
                val sslParams = created.sslParameters
                sslParams.serverNames = listOf<SNIServerName>(SNIHostName(host))
                created.sslParameters = sslParams
                created.connect(InetSocketAddress(host, 443), 4000)
                created.soTimeout = 20_000
                created.startHandshake()

                val ins = BufferedInputStream(created.inputStream, 16384)
                val out = created.outputStream
                performWsHandshake(ins, out, host, path)

                val qs = "qs_x4_" + (100000 + wsRng.nextInt(899999))
                states.clear()
                subscribed.clear()
                quoteSessionId = qs
                activeSock = created
                activeOut = out

                sendTvPacket(out, """{"m":"set_auth_token","p":["unauthorized_user_token"]}""")
                sendTvPacket(out, """{"m":"quote_create_session","p":["$qs"]}""")
                val fields = listOf(
                    qs,
                    "lp",
                    "ch",
                    "chp",
                    "prev_close_price",
                    "current_session",
                    "lp_time",
                    "rtc",
                    "rch",
                    "rchp",
                    "rtc_time",
                    "short_name",
                    "description",
                    "currency_code",
                    "update_mode"
                )
                sendTvPacket(out, JSONObject().put("m", "quote_set_fields").put("p", JSONArray(fields)).toString())

                synchronized(lock) {
                    connected = true
                    connecting = false
                    lock.notifyAll()
                }
                subscribeMissingIfConnected(initialTickers)

                val fragBuf = ByteArrayOutputStream()
                var fragOpcode = 0
                while (true) {
                    if (System.currentTimeMillis() - lastDemandMs.get() > WS_IDLE_TIMEOUT_MS) {
                        try {
                            sendWsFrame(out, 0x8, ByteArray(0))
                        } catch (_: Exception) {
                        }
                        break
                    }
                    val hdr2 = ByteArray(2)
                    try {
                        readExact(ins, hdr2, 2)
                    } catch (_: java.net.SocketTimeoutException) {
                        continue
                    }
                    val b0 = hdr2[0].toInt() and 0xFF
                    val b1 = hdr2[1].toInt() and 0xFF
                    val fin = (b0 and 0x80) != 0
                    val opcode = b0 and 0x0F
                    val isMasked = (b1 and 0x80) != 0
                    var payloadLen = (b1 and 0x7F).toLong()
                    if (payloadLen == 126L) {
                        val ext = ByteArray(2)
                        readExact(ins, ext, 2)
                        payloadLen = (((ext[0].toInt() and 0xFF) shl 8) or (ext[1].toInt() and 0xFF)).toLong()
                    } else if (payloadLen == 127L) {
                        val ext = ByteArray(8)
                        readExact(ins, ext, 8)
                        var v = 0L
                        for (k in 0 until 8) {
                            v = (v shl 8) or (ext[k].toInt() and 0xFF).toLong()
                        }
                        payloadLen = v
                    }
                    if (payloadLen < 0L || payloadLen > 1_048_576L) break
                    val pLen = payloadLen.toInt()
                    val maskKey = if (isMasked) {
                        val mk = ByteArray(4)
                        readExact(ins, mk, 4)
                        mk
                    } else null
                    val data = ByteArray(pLen)
                    if (pLen > 0) readExact(ins, data, pLen)
                    if (maskKey != null) {
                        for (i in 0 until pLen) {
                            data[i] = ((data[i].toInt() and 0xFF) xor (maskKey[i and 3].toInt() and 0xFF)).toByte()
                        }
                    }

                    when (opcode) {
                        0x8 -> break
                        0x9 -> sendWsFrame(out, 0xA, data)
                        0xA -> {}
                        0x1 -> {
                            if (fin) {
                                onWsTextMessage(out, data.toString(Charsets.UTF_8))
                            } else {
                                fragBuf.reset()
                                fragBuf.write(data)
                                fragOpcode = 0x1
                            }
                        }
                        0x0 -> {
                            if (fragOpcode == 0x1) {
                                fragBuf.write(data)
                                if (fin) {
                                    val full = fragBuf.toByteArray().toString(Charsets.UTF_8)
                                    fragBuf.reset()
                                    fragOpcode = 0
                                    onWsTextMessage(out, full)
                                }
                            }
                        }
                    }
                }
            } catch (_: Exception) {
            } finally {
                activeOut = null
                activeSock = null
                quoteSessionId = ""
                subscribed.clear()
                try {
                    sock?.close()
                } catch (_: Exception) {
                }
                synchronized(lock) {
                    connected = false
                    connecting = false
                    lock.notifyAll()
                }
            }
        }

        private fun onWsTextMessage(out: OutputStream, text: String) {
            var idx = 0
            var updatedAny = false
            while (idx < text.length) {
                if (!text.startsWith("~m~", idx)) break
                val secondMarker = text.indexOf("~m~", idx + 3)
                if (secondMarker < 0) break
                val declaredLen = text.substring(idx + 3, secondMarker).toIntOrNull() ?: break
                val bodyStart = secondMarker + 3
                var bodyEnd = (bodyStart + declaredLen).coerceAtMost(text.length)
                if (bodyEnd < text.length && !text.startsWith("~m~", bodyEnd)) {
                    val resync = text.indexOf("~m~", bodyStart)
                    bodyEnd = if (resync >= 0) resync else text.length
                }
                val body = text.substring(bodyStart, bodyEnd)
                idx = bodyEnd

                if (body.startsWith("~h~")) {
                    try {
                        sendTvPacket(out, body)
                    } catch (_: Exception) {
                    }
                } else if (body.startsWith("{")) {
                    if (parseQsdPacket(body)) {
                        updatedAny = true
                    }
                }
            }
            if (updatedAny) {
                synchronized(lock) {
                    lock.notifyAll()
                }
            }
        }

        private fun parseQsdPacket(jsonStr: String): Boolean {
            return try {
                val msg = JSONObject(jsonStr)
                if (msg.optString("m", "") != "qsd") return false
                val pArr = msg.optJSONArray("p") ?: return false
                if (pArr.length() < 2) return false
                val item = pArr.optJSONObject(1) ?: return false
                val sym = item.optString("n", "").trim().uppercase(Locale.US)
                if (sym.isEmpty()) return false
                val v = item.optJSONObject("v") ?: return false

                val prevState = states[sym]
                val lp = v.optDouble("lp", Double.NaN).takeIf { it.isFinite() && it > 0.0 }
                val ch = v.optDouble("ch", Double.NaN).takeIf { it.isFinite() }
                val chp = v.optDouble("chp", Double.NaN).takeIf { it.isFinite() }
                val prevClose = v.optDouble("prev_close_price", Double.NaN).takeIf { it.isFinite() && it > 0.0 }
                val rtc = v.optDouble("rtc", Double.NaN).takeIf { it.isFinite() && it > 0.0 }
                val rch = v.optDouble("rch", Double.NaN).takeIf { it.isFinite() }
                val rchp = v.optDouble("rchp", Double.NaN).takeIf { it.isFinite() }
                val rtcTime = if (v.has("rtc_time") && !v.isNull("rtc_time")) v.optLong("rtc_time", 0L).takeIf { it > 0L } else null
                val lpTime = if (v.has("lp_time") && !v.isNull("lp_time")) v.optLong("lp_time", 0L).takeIf { it > 0L } else null
                val sess = if (v.has("current_session") && !v.isNull("current_session")) v.optString("current_session", "") else null
                val desc = if (v.has("description") && !v.isNull("description")) v.optString("description", "") else null
                val shortName = if (v.has("short_name") && !v.isNull("short_name")) v.optString("short_name", "") else null
                val curCode = if (v.has("currency_code") && !v.isNull("currency_code")) v.optString("currency_code", "") else null
                val updMode = if (v.has("update_mode") && !v.isNull("update_mode")) v.optString("update_mode", "") else null

                val mergedPrice = lp ?: prevState?.price
                val mergedPrev = prevClose ?: prevState?.prevClose
                val mergedChg = ch
                    ?: (if (lp != null && mergedPrev != null) lp - mergedPrev else prevState?.chg)
                val mergedPct = chp
                    ?: (if (mergedChg != null && mergedPrev != null && mergedPrev != 0.0) (mergedChg / mergedPrev) * 100.0 else prevState?.pct)
                val mergedRtc = rtc ?: prevState?.rtc
                val mergedRch = rch ?: prevState?.rch
                val mergedRchp = rchp ?: prevState?.rchp
                val mergedRtcTime = rtcTime ?: (prevState?.rtcTime ?: 0L)
                val mergedLpTime = lpTime ?: (prevState?.lpTime ?: 0L)
                val mergedName = when {
                    !desc.isNullOrEmpty() -> desc
                    !shortName.isNullOrEmpty() -> shortName
                    else -> prevState?.name ?: ""
                }
                val mergedCur = if (!curCode.isNullOrEmpty()) curCode else (prevState?.cur ?: "")
                val mergedSess = sess ?: (prevState?.currentSession ?: "")
                val mergedMode = updMode ?: (prevState?.updateMode ?: "")

                states[sym] = TvSymState(
                    price = mergedPrice,
                    chg = mergedChg,
                    pct = mergedPct,
                    prevClose = mergedPrev,
                    rtc = mergedRtc,
                    rch = mergedRch,
                    rchp = mergedRchp,
                    rtcTime = mergedRtcTime,
                    lpTime = mergedLpTime,
                    name = mergedName,
                    cur = mergedCur,
                    currentSession = mergedSess,
                    updateMode = mergedMode,
                    updatedAtMs = System.currentTimeMillis()
                )
                mergedPrice != null
            } catch (_: Exception) {
                false
            }
        }

        private fun performWsHandshake(ins: InputStream, out: OutputStream, host: String, path: String) {
            val keyBytes = ByteArray(16)
            wsRng.nextBytes(keyBytes)
            val wsKey = Base64.encodeToString(keyBytes, Base64.NO_WRAP)
            val req = buildString {
                append("GET ").append(path).append(" HTTP/1.1\r\n")
                append("Host: ").append(host).append("\r\n")
                append("Upgrade: websocket\r\n")
                append("Connection: Upgrade\r\n")
                append("Sec-WebSocket-Key: ").append(wsKey).append("\r\n")
                append("Sec-WebSocket-Version: 13\r\n")
                append("Origin: https://data.tradingview.com\r\n")
                append("User-Agent: ").append(UA_BROWSER).append("\r\n")
                append("\r\n")
            }
            out.write(req.toByteArray(Charsets.US_ASCII))
            out.flush()

            val hdrBytes = ByteArrayOutputStream(512)
            var crlfState = 0
            while (hdrBytes.size() < 8192) {
                val b = ins.read()
                if (b < 0) throw EOFException("WS handshake EOF")
                hdrBytes.write(b)
                crlfState = when (crlfState) {
                    0 -> if (b == 13) 1 else 0
                    1 -> if (b == 10) 2 else if (b == 13) 1 else 0
                    2 -> if (b == 13) 3 else 0
                    3 -> if (b == 10) 4 else if (b == 13) 1 else 0
                    else -> 0
                }
                if (crlfState == 4) break
            }
            val firstLine = hdrBytes.toByteArray().toString(Charsets.US_ASCII).lineSequence().firstOrNull() ?: ""
            if (!firstLine.contains(" 101 ")) {
                throw IllegalStateException("WS upgrade rejected: $firstLine")
            }
        }

        private fun sendTvPacket(out: OutputStream, body: String) {
            val framed = "~m~${body.length}~m~$body"
            sendWsFrame(out, 0x1, framed.toByteArray(Charsets.UTF_8))
        }

        @Synchronized
        private fun sendWsFrame(out: OutputStream, opcode: Int, payload: ByteArray) {
            val mask = ByteArray(4)
            wsRng.nextBytes(mask)
            val header = ByteArrayOutputStream(14)
            header.write(0x80 or (opcode and 0x0F))
            val len = payload.size
            when {
                len < 126 -> header.write(0x80 or len)
                len <= 65535 -> {
                    header.write(0x80 or 126)
                    header.write((len ushr 8) and 0xFF)
                    header.write(len and 0xFF)
                }
                else -> {
                    header.write(0x80 or 127)
                    val l = len.toLong()
                    for (shift in 56 downTo 0 step 8) {
                        header.write(((l ushr shift) and 0xFFL).toInt())
                    }
                }
            }
            header.write(mask)
            val masked = ByteArray(len)
            for (i in 0 until len) {
                val p = payload[i].toInt() and 0xFF
                val m = mask[i and 3].toInt() and 0xFF
                masked[i] = (p xor m).toByte()
            }
            out.write(header.toByteArray())
            if (len > 0) out.write(masked)
            out.flush()
        }

        private fun readExact(ins: InputStream, buf: ByteArray, len: Int) {
            var off = 0
            while (off < len) {
                val n = ins.read(buf, off, len - off)
                if (n < 0) throw EOFException("WS EOF")
                off += n
            }
        }
    }

    private fun classifyTvSource(sym: String, updateMode: String): String {
        if (updateMode.contains("delayed", ignoreCase = true)) return "TV-DLY"
        val u = sym.uppercase(Locale.US)
        val isCfd = (u.startsWith("OANDA:") || u.startsWith("FOREXCOM:") || u.startsWith("PEPPERSTONE:") || u.startsWith("CAPITALCOM:")) &&
            (u.contains("225") || u.contains("SPX") || u.contains("NAS") || u.contains("US30") || u.contains("US500") ||
                u.contains("XAU") || u.contains("GOLD") || u.contains("OIL") || u.contains("DE40") || u.contains("UK100"))
        return if (isCfd) "RT-CFD" else "TV-RT"
    }

    private val PRESET_MAP: Map<String, SymbolSpec> = mapOf(
        "NI225" to SymbolSpec(
            id = "NI225",
            tv = listOf("OANDA:JP225YJPY", "FOREXCOM:JP225", "OANDA:JP225USD"),
            yf = "NKD=F",
            yfAlt = "^N225",
            spotYjCode = "998407.O",
            spotTv = "TVC:NI225",
            spotYf = "^N225",
            name = "Nikkei 225 CFD",
            cur = "JPY"
        ),
        "JP225" to SymbolSpec(
            id = "JP225",
            tv = listOf("OANDA:JP225YJPY", "FOREXCOM:JP225", "OANDA:JP225USD"),
            yf = "NKD=F",
            yfAlt = "^N225",
            spotYjCode = "998407.O",
            spotTv = "TVC:NI225",
            spotYf = "^N225",
            name = "Nikkei 225 CFD",
            cur = "JPY"
        ),
        "NK225" to SymbolSpec(
            id = "NK225",
            tv = listOf("OANDA:JP225YJPY", "FOREXCOM:JP225", "OANDA:JP225USD"),
            yf = "NKD=F",
            yfAlt = "^N225",
            spotYjCode = "998407.O",
            spotTv = "TVC:NI225",
            spotYf = "^N225",
            name = "Nikkei 225 CFD",
            cur = "JPY"
        ),
        "N225" to SymbolSpec(
            id = "N225",
            tv = listOf("TVC:NI225"),
            yf = "^N225",
            yjCode = "998407.O",
            name = "Nikkei 225 Spot",
            cur = "JPY"
        ),
        "TOPIX" to SymbolSpec(
            id = "TOPIX",
            tv = listOf("TVC:TOPIX", "TSE:TOPIX"),
            yf = "1306.T",
            yjCode = "998405.T",
            name = "TOPIX",
            cur = "JPY"
        ),
        "SPX" to SymbolSpec(
            id = "SPX",
            tv = listOf("SP:SPX", "TVC:SPX"),
            cfdTv = listOf("OANDA:SPX500USD", "FOREXCOM:SPX500"),
            yf = "ES=F",
            yfAlt = "^GSPC",
            spotTv = "SP:SPX",
            spotYf = "^GSPC",
            name = "S&P 500",
            cur = "USD"
        ),
        "SP500" to SymbolSpec(
            id = "SP500",
            tv = listOf("SP:SPX", "TVC:SPX"),
            cfdTv = listOf("OANDA:SPX500USD", "FOREXCOM:SPX500"),
            yf = "ES=F",
            yfAlt = "^GSPC",
            spotTv = "SP:SPX",
            spotYf = "^GSPC",
            name = "S&P 500",
            cur = "USD"
        ),
        "US500" to SymbolSpec(
            id = "US500",
            tv = listOf("OANDA:SPX500USD", "FOREXCOM:SPX500"),
            yf = "ES=F",
            yfAlt = "^GSPC",
            spotTv = "SP:SPX",
            spotYf = "^GSPC",
            name = "US500 CFD",
            cur = "USD"
        ),
        "NDX" to SymbolSpec(
            id = "NDX",
            tv = listOf("NASDAQ:NDX", "TVC:NDX"),
            cfdTv = listOf("OANDA:NAS100USD", "FOREXCOM:NAS100"),
            yf = "NQ=F",
            yfAlt = "^NDX",
            spotTv = "NASDAQ:NDX",
            spotYf = "^NDX",
            name = "NASDAQ 100",
            cur = "USD"
        ),
        "NAS100" to SymbolSpec(
            id = "NAS100",
            tv = listOf("OANDA:NAS100USD", "FOREXCOM:NAS100"),
            yf = "NQ=F",
            yfAlt = "^NDX",
            spotTv = "NASDAQ:NDX",
            spotYf = "^NDX",
            name = "NAS100 CFD",
            cur = "USD"
        ),
        "DJI" to SymbolSpec(
            id = "DJI",
            tv = listOf("DJ:DJI", "TVC:DJI"),
            cfdTv = listOf("OANDA:US30USD", "FOREXCOM:US30"),
            yf = "YM=F",
            yfAlt = "^DJI",
            spotTv = "DJ:DJI",
            spotYf = "^DJI",
            name = "Dow Jones",
            cur = "USD"
        ),
        "US30" to SymbolSpec(
            id = "US30",
            tv = listOf("OANDA:US30USD", "FOREXCOM:US30"),
            yf = "YM=F",
            yfAlt = "^DJI",
            spotTv = "DJ:DJI",
            spotYf = "^DJI",
            name = "US30 CFD",
            cur = "USD"
        ),
        "VIX" to SymbolSpec(
            id = "VIX",
            tv = listOf("TVC:VIX", "CBOE:VIX"),
            yf = "^VIX",
            name = "VIX Index",
            cur = "USD"
        ),
        "GOLD" to SymbolSpec(
            id = "GOLD",
            tv = listOf("OANDA:XAUUSD", "FOREXCOM:XAUUSD", "TVC:GOLD"),
            yf = "GC=F",
            name = "Gold / USD",
            cur = "USD"
        ),
        "XAUUSD" to SymbolSpec(
            id = "XAUUSD",
            tv = listOf("OANDA:XAUUSD", "FOREXCOM:XAUUSD", "TVC:GOLD"),
            yf = "GC=F",
            name = "Gold / USD",
            cur = "USD"
        ),
        "BTCUSD" to SymbolSpec(
            id = "BTCUSD",
            tv = listOf("COINBASE:BTCUSD", "BITSTAMP:BTCUSD"),
            yf = "BTC-USD",
            cbProduct = "BTC-USD",
            name = "BTC / USD",
            cur = "USD"
        ),
        "BTC" to SymbolSpec(
            id = "BTC",
            tv = listOf("COINBASE:BTCUSD", "BITSTAMP:BTCUSD"),
            yf = "BTC-USD",
            cbProduct = "BTC-USD",
            name = "BTC / USD",
            cur = "USD"
        ),
        "ETHUSD" to SymbolSpec(
            id = "ETHUSD",
            tv = listOf("COINBASE:ETHUSD", "BITSTAMP:ETHUSD"),
            yf = "ETH-USD",
            cbProduct = "ETH-USD",
            name = "ETH / USD",
            cur = "USD"
        ),
        "USDJPY" to SymbolSpec(
            id = "USDJPY",
            tv = listOf("OANDA:USDJPY", "FX:USDJPY"),
            yf = "JPY=X",
            name = "USD / JPY",
            cur = "JPY"
        ),
        "9984" to SymbolSpec(
            id = "9984",
            tv = listOf("TSE:9984"),
            yf = "9984.T",
            yjCode = "9984.T",
            name = "SoftBank Group",
            cur = "JPY"
        ),
        "285A" to SymbolSpec(
            id = "285A",
            tv = listOf("TSE:285A"),
            yf = "285A.T",
            yjCode = "285A.T",
            name = "Kioxia HD",
            cur = "JPY"
        )
    )

    private val YF_INDEX_ALIAS = mapOf(
        "SPX" to "^GSPC",
        "SP500" to "^GSPC",
        "NDX" to "^NDX",
        "DJI" to "^DJI",
        "VIX" to "^VIX",
        "NI225" to "^N225",
        "GOLD" to "GC=F"
    )

    fun executeLocalStockUrl(
        urlStr: String,
        wantZlib: Boolean,
        isCancelled: () -> Boolean = { false }
    ): HttpProxyEngine.ProxyResponse {
        return try {
            val uri = Uri.parse(urlStr)
            val rawSymbols = (uri.getQueryParameter("symbols") ?: "NI225,SPX,BTCUSD,9984,285A").trim()
            val wantChart = uri.getQueryParameter("chart") == "1" || uri.getQueryParameter("chart") == "true"
            val range = validateRange(uri.getQueryParameter("range") ?: "1d")

            val symbols = rawSymbols.split(",")
                .map { it.trim().uppercase(Locale.US) }
                .filter { it.isNotEmpty() }
                .distinct()
                .take(12)

            if (symbols.isEmpty()) {
                return errorJson("no symbols")
            }

            val cacheKey = "${symbols.joinToString(",")}|$wantChart|$range"
            val nowMs = System.currentTimeMillis()
            val hit = microCache[cacheKey]
            if (hit != null && (nowMs - hit.tsMs) in 0..MICRO_CACHE_MS) {
                return wrapPayload(hit.jsonBytes, wantZlib, "rt-stock(cached)")
            }

            val specs = symbols.map { resolveSymbol(it) }

            // Launch live TradingView WebSocket stream + REST fallback + Yahoo JP + Coinbase + Charts concurrently
            val tvFuture = workerPool.submit(Callable {
                if (isCancelled()) emptyMap() else fetchTradingViewHybrid(specs, isCancelled)
            })

            val yjFutures = HashMap<String, java.util.concurrent.Future<QuoteTick?>>()
            val cbFutures = HashMap<String, java.util.concurrent.Future<QuoteTick?>>()
            val chartFutures = HashMap<String, java.util.concurrent.Future<ChartResult?>>()

            for (spec in specs) {
                if (spec.yjCode != null && !yjFutures.containsKey(spec.yjCode)) {
                    val code = spec.yjCode
                    yjFutures[code] = workerPool.submit(Callable {
                        if (isCancelled()) null else fetchJpEquityRealtime(code)
                    })
                }
                if (spec.spotYjCode != null && !yjFutures.containsKey(spec.spotYjCode)) {
                    val scode = spec.spotYjCode
                    yjFutures[scode] = workerPool.submit(Callable {
                        if (isCancelled()) null else fetchJpEquityRealtime(scode)
                    })
                }
                if (spec.cbProduct != null && !cbFutures.containsKey(spec.cbProduct)) {
                    val prod = spec.cbProduct
                    cbFutures[prod] = workerPool.submit(Callable {
                        if (isCancelled()) null else fetchCoinbaseRealtime(prod)
                    })
                }
                if ((wantChart || spec.isUsEquity || spec.yjCode == null) && spec.yf != null) {
                    chartFutures[spec.id] = workerPool.submit(Callable {
                        if (isCancelled()) return@Callable null
                        fetchYahooGlobalChart(spec.yf, range, includePrePost = spec.isUsEquity)
                            ?: (if (spec.yfAlt != null && spec.yfAlt != spec.yf) {
                                fetchYahooGlobalChart(spec.yfAlt, range, includePrePost = spec.isUsEquity)
                            } else null)
                    })
                }
            }

            val tvMap: Map<String, QuoteTick> = try {
                tvFuture.get(10, TimeUnit.SECONDS)
            } catch (_: Exception) {
                emptyMap()
            }

            val itemsArr = JSONArray()
            for (spec in specs) {
                if (isCancelled()) return errorJson("cancelled")

                val yjTick = spec.yjCode?.let { code ->
                    try { yjFutures[code]?.get(9, TimeUnit.SECONDS) } catch (_: Exception) { null }
                }
                val cbTick = spec.cbProduct?.let { prod ->
                    try { cbFutures[prod]?.get(7, TimeUnit.SECONDS) } catch (_: Exception) { null }
                }
                val initialChart: ChartResult? = try {
                    chartFutures[spec.id]?.get(10, TimeUnit.SECONDS)
                } catch (_: Exception) {
                    null
                }

                var matchedTv = spec.tv.firstOrNull() ?: ""
                var foundPrimaryTv: QuoteTick? = null
                for (cand in spec.tv) {
                    val tick = tvMap[cand.uppercase(Locale.US)]
                    if (tick != null) {
                        foundPrimaryTv = tick
                        matchedTv = cand
                        break
                    }
                }

                var matchedCfdTv = ""
                var foundCfdTv: QuoteTick? = null
                for (cand in spec.cfdTv) {
                    val tick = tvMap[cand.uppercase(Locale.US)]
                    if (tick != null) {
                        foundCfdTv = tick
                        matchedCfdTv = cand
                        break
                    }
                }

                // For cash indices with 24h CFD counterparts (SPX, NDX, DJI):
                // Use official cash index while regular market is open ("market"), otherwise track live 24h CFD!
                val pTv = foundPrimaryTv
                val cTv = foundCfdTv
                val tvTick: QuoteTick? = if (cTv != null && (pTv == null || pTv.marketSession != "market")) {
                    matchedTv = matchedCfdTv
                    cTv
                } else {
                    pTv
                }

                val primaryChosen: QuoteTick? = when {
                    yjTick != null -> yjTick
                    cbTick != null -> cbTick
                    spec.isUsEquity -> mergeUsRealtime(tvTick, initialChart, spec)
                    tvTick != null -> tvTick
                    else -> null
                }

                val chartData: ChartResult? = if (primaryChosen == null && initialChart == null && spec.yf != null) {
                    fetchYahooGlobalChart(spec.yf, range, includePrePost = spec.isUsEquity)
                } else {
                    initialChart
                }

                val chartPrice: Double? = chartData?.price
                val chosen: QuoteTick? = when {
                    primaryChosen != null -> primaryChosen
                    chartData != null && chartPrice != null -> QuoteTick(
                        name = chartData.name,
                        price = chartPrice,
                        chg = chartData.chg,
                        pct = chartData.pct,
                        prevClose = chartData.prevClose,
                        cur = chartData.cur.ifEmpty { spec.cur },
                        src = "YF-1M"
                    )
                    else -> null
                }

                if (chosen == null) {
                    itemsArr.put(JSONObject().apply {
                        put("id", spec.id)
                        put("name", spec.name.ifEmpty { spec.id })
                        put("tv", matchedTv)
                        put("src", "ERR")
                        put("price", JSONObject.NULL)
                        put("chg", JSONObject.NULL)
                        put("pct", JSONObject.NULL)
                        put("cur", spec.cur)
                        put("err", "unavailable")
                    })
                    continue
                }

                val displayBaseName = if (chosen.src == "RT-CFD" && spec.cfdTv.isNotEmpty() && !spec.name.endsWith("CFD")) {
                    "${spec.name} CFD"
                } else {
                    spec.name.ifEmpty { chosen.name.ifEmpty { spec.id } }
                }

                val itemObj = JSONObject().apply {
                    put("id", spec.id)
                    put("name", cleanAsciiSafeName(displayBaseName, spec.id))
                    put("tv", matchedTv)
                    put("src", chosen.src)
                    if (chosen.sess.isNotEmpty()) put("sess", chosen.sess)
                    putRoundSmart("price", chosen.price)
                    putRoundSmart("chg", chosen.chg)
                    putRoundFixed("pct", chosen.pct, 2)
                    put("cur", chosen.cur.ifEmpty { spec.cur })
                }

                // Populate sub-line: CFD-vs-Spot spread (when chosen is CFD) OR US Extended-Hours vs Regular close
                val showSpotSpread = (spec.spotYjCode != null || spec.spotTv != null || spec.spotYf != null) &&
                    (spec.cfdTv.isEmpty() || chosen.src == "RT-CFD")
                if (showSpotSpread) {
                    val spotYj = spec.spotYjCode?.let { scode ->
                        try { yjFutures[scode]?.get(6, TimeUnit.SECONDS) } catch (_: Exception) { null }
                    }
                    val spotPrice: Double? = spotYj?.price
                        ?: spec.spotTv?.let { tvMap[it.uppercase(Locale.US)]?.price }
                        ?: spec.spotYf?.let { fetchYahooGlobalChart(it, "1d", false)?.price }

                    if (spotPrice != null && spotPrice.isFinite() && spotPrice != 0.0) {
                        val diff = chosen.price - spotPrice
                        itemObj.putRoundSmart("spot", spotPrice)
                        itemObj.putRoundSmart("spread", diff)
                        itemObj.putRoundFixed("spreadPct", (diff / spotPrice) * 100.0, 2)
                    }
                } else if (chosen.regPrice != null && chosen.extDiff != null && chosen.extPct != null) {
                    itemObj.put("spotLabel", "Reg")
                    itemObj.put("diffLabel", chosen.sess.ifEmpty { "Ext" })
                    itemObj.putRoundSmart("spot", chosen.regPrice)
                    itemObj.putRoundSmart("spread", chosen.extDiff)
                    itemObj.putRoundFixed("spreadPct", chosen.extPct, 2)
                }

                if (wantChart && chartData != null && chartData.pts.isNotEmpty()) {
                    val mergedPts = ArrayList<Double>(chartData.pts.size + 1)
                    mergedPts.addAll(chartData.pts)
                    if (range == "1d" && chosen.price.isFinite()) {
                        val lastPt = mergedPts.lastOrNull()
                        if (lastPt == null || abs(lastPt - chosen.price) > 1e-6) {
                            mergedPts.add(roundSmartVal(chosen.price))
                        }
                    }
                    if (mergedPts.size >= 2) {
                        val ds = downsample(mergedPts, 36)
                        val ptsJson = JSONArray()
                        for (v in ds) ptsJson.put(v)
                        itemObj.put("pts", ptsJson)
                        val pv = chosen.prevClose ?: chartData.prevClose
                        if (pv != null && pv.isFinite()) {
                            itemObj.putRoundSmart("prev", pv)
                        }
                    }
                }

                itemsArr.put(itemObj)
            }

            val jst = TimeZone.getTimeZone("Asia/Tokyo")
            val now = Date()
            val fmtHms = SimpleDateFormat("HH:mm:ss", Locale.US).apply { timeZone = jst }
            val fmtMd = SimpleDateFormat("MM/dd", Locale.US).apply { timeZone = jst }

            val outJson = JSONObject().apply {
                put("ok", true)
                put("ver", ENGINE_VER)
                put("ts", now.time / 1000L)
                put("updated", fmtHms.format(now))
                put("date", fmtMd.format(now))
                put("items", itemsArr)
            }.toString().toByteArray(Charsets.UTF_8)

            microCache[cacheKey] = CachedPayload(System.currentTimeMillis(), outJson)
            wrapPayload(outJson, wantZlib, "rt-stock(${symbols.size})")
        } catch (e: Exception) {
            errorJson("${e.javaClass.simpleName}: ${e.message ?: "err"}")
        }
    }

    /**
     * Queries live tick-by-tick TradingView WebSocket first; fills any missing symbols via /global/scan REST.
     */
    private fun fetchTradingViewHybrid(specs: List<SymbolSpec>, isCancelled: () -> Boolean): Map<String, QuoteTick> {
        val tickers = LinkedHashSet<String>()
        val groups = ArrayList<List<String>>()

        for (s in specs) {
            if (s.yjCode != null || s.cbProduct != null) continue
            val grp = ArrayList<String>()
            for (t in s.cfdTv) {
                if (t.isNotEmpty()) {
                    tickers.add(t)
                    grp.add(t)
                }
            }
            for (t in s.tv) {
                if (t.isNotEmpty()) {
                    tickers.add(t)
                    grp.add(t)
                }
            }
            if (!s.spotTv.isNullOrEmpty()) {
                tickers.add(s.spotTv)
            }
            if (grp.isNotEmpty()) groups.add(grp)
        }
        if (tickers.isEmpty()) return emptyMap()

        val merged = HashMap<String, QuoteTick>()
        val wsQuotes = TvRealtimeHub.queryQuotes(tickers, groups, maxWaitMs = 2600L, isCancelled = isCancelled)
        merged.putAll(wsQuotes)

        val needRestFallback = groups.any { grp -> grp.none { merged.containsKey(it.uppercase(Locale.US)) } }
        if (needRestFallback && !isCancelled()) {
            val scanQuotes = fetchTradingViewScannerRest(tickers)
            for ((k, v) in scanQuotes) {
                merged.putIfAbsent(k.uppercase(Locale.US), v)
            }
        }
        return merged
    }

    private fun currentUsMarketSession(): String {
        val cal = Calendar.getInstance(TimeZone.getTimeZone("America/New_York"))
        val dow = cal.get(Calendar.DAY_OF_WEEK)
        val mins = cal.get(Calendar.HOUR_OF_DAY) * 60 + cal.get(Calendar.MINUTE)
        if (dow in Calendar.MONDAY..Calendar.FRIDAY) {
            if (mins in 240 until 570) return "PRE"
            if (mins in 570 until 960) return "REG"
        }
        return "POST"
    }

    private fun mergeUsRealtime(tv: QuoteTick?, yf: ChartResult?, spec: SymbolSpec): QuoteTick? {
        val regP = yf?.price ?: tv?.price
        val prevClose = yf?.prevClose ?: tv?.prevClose
        val regTime = maxOf(yf?.regTime ?: 0L, tv?.regTime ?: 0L)
        val usSess = currentUsMarketSession()

        if (regP != null && regP.isFinite() && regP > 0.0) {
            val tvPostTime = tv?.postTime ?: 0L
            val yfPostTime = yf?.postTime ?: 0L
            val tvHasPost = tv?.postPrice != null && (tvPostTime > regTime || tv.marketSession.contains("post", ignoreCase = true) || (tvPostTime == 1L && usSess == "POST"))
            val yfHasPost = yf?.postPrice != null && (yfPostTime > regTime && yfPostTime > 0L)

            val tvPreTime = tv?.preTime ?: 0L
            val yfPreTime = yf?.preTime ?: 0L
            val tvHasPre = tv?.prePrice != null && (tvPreTime > regTime || tv.marketSession.contains("pre", ignoreCase = true) || (tvPreTime == 1L && usSess == "PRE"))
            val yfHasPre = yf?.prePrice != null && (yfPreTime > regTime && yfPreTime > 0L)

            fun buildPostTick(): QuoteTick {
                val useTv = tvHasPost && (!yfHasPost || tvPostTime >= yfPostTime)
                val postP = if (useTv) tv!!.postPrice!! else yf!!.postPrice!!
                val basePrev = prevClose ?: regP
                val totalChg = postP - basePrev
                val totalPct = if (basePrev != 0.0) (totalChg / basePrev) * 100.0 else 0.0
                val extDiff = (if (useTv) tv?.postChg else yf?.postChg) ?: (postP - regP)
                val extPct = (if (useTv) tv?.postPct else yf?.postPct) ?: (if (regP != 0.0) (extDiff / regP) * 100.0 else 0.0)
                return QuoteTick(
                    name = tv?.name ?: (yf?.name ?: spec.id),
                    price = postP,
                    chg = totalChg,
                    pct = totalPct,
                    prevClose = basePrev,
                    cur = yf?.cur?.ifEmpty { tv?.cur ?: spec.cur } ?: (tv?.cur?.ifEmpty { spec.cur } ?: spec.cur),
                    src = "RT-AFT",
                    sess = "AFT",
                    regPrice = regP,
                    extDiff = extDiff,
                    extPct = extPct
                )
            }

            fun buildPreTick(): QuoteTick {
                val useTv = tvHasPre && (!yfHasPre || tvPreTime >= yfPreTime)
                val preP = if (useTv) tv!!.prePrice!! else yf!!.prePrice!!
                val extDiff = (if (useTv) tv?.preChg else yf?.preChg) ?: (preP - regP)
                val extPct = (if (useTv) tv?.prePct else yf?.prePct) ?: (if (regP != 0.0) (extDiff / regP) * 100.0 else 0.0)
                return QuoteTick(
                    name = tv?.name ?: (yf?.name ?: spec.id),
                    price = preP,
                    chg = extDiff,
                    pct = extPct,
                    prevClose = regP,
                    cur = yf?.cur?.ifEmpty { tv?.cur ?: spec.cur } ?: (tv?.cur?.ifEmpty { spec.cur } ?: spec.cur),
                    src = "RT-PRE",
                    sess = "PRE",
                    regPrice = regP,
                    extDiff = extDiff,
                    extPct = extPct
                )
            }

            if (usSess == "PRE") {
                if (tvHasPre || yfHasPre) return buildPreTick()
                if (tvHasPost || yfHasPost) return buildPostTick()
            } else {
                if (tvHasPost || yfHasPost) return buildPostTick()
                if (tvHasPre || yfHasPre) return buildPreTick()
            }
        }

        if (tv != null) return tv
        if (yf != null && yf.price != null) {
            return QuoteTick(
                name = yf.name,
                price = yf.price,
                chg = yf.chg,
                pct = yf.pct,
                prevClose = yf.prevClose,
                cur = yf.cur.ifEmpty { spec.cur },
                src = "YF-RT",
                sess = "RT"
            )
        }
        return null
    }

    private fun resolveSymbol(raw: String): SymbolSpec {
        PRESET_MAP[raw]?.let { return it }

        if (raw.contains(":")) {
            val parts = raw.split(":", limit = 2)
            val ex = parts[0]
            val sym = parts[1]
            if (ex == "TSE" || ex == "TYO") {
                return SymbolSpec(
                    id = raw,
                    tv = listOf("TSE:$sym"),
                    yf = "$sym.T",
                    yjCode = "$sym.T",
                    cur = "JPY"
                )
            }
            if (ex == "FX" || ex == "OANDA" || ex == "FOREXCOM") {
                val yf = if (sym.length == 6) "$sym=X" else sym
                val cur = if (sym.length == 6) sym.substring(3) else "USD"
                return SymbolSpec(id = raw, tv = listOf(raw), yf = yf, cur = cur)
            }
            if (ex == "COINBASE" || ex == "BITSTAMP" || ex == "BINANCE") {
                val cb = when {
                    sym.endsWith("USDT") -> sym.dropLast(4) + "-USD"
                    sym.endsWith("USD") -> sym.dropLast(3) + "-USD"
                    else -> null
                }
                return SymbolSpec(id = raw, tv = listOf(raw), yf = cb, cbProduct = cb, cur = "USD")
            }
            val isUs = (ex == "NASDAQ" || ex == "NYSE" || ex == "AMEX")
            return SymbolSpec(
                id = raw,
                tv = listOf(raw),
                yf = YF_INDEX_ALIAS[sym] ?: sym,
                isUsEquity = isUs,
                cur = "USD"
            )
        }

        if (Regex("^[0-9][0-9A-Z]{3}$").matches(raw)) {
            return SymbolSpec(
                id = raw,
                tv = listOf("TSE:$raw"),
                yf = "$raw.T",
                yjCode = "$raw.T",
                cur = "JPY"
            )
        }
        if (Regex("^[0-9][0-9A-Z]{3}\\.T$").matches(raw)) {
            val code = raw.substring(0, 4)
            return SymbolSpec(
                id = code,
                tv = listOf("TSE:$code"),
                yf = raw,
                yjCode = raw,
                cur = "JPY"
            )
        }
        if (Regex("^[A-Z]{6}$").matches(raw) &&
            (raw.endsWith("JPY") || raw.endsWith("USD") || raw.startsWith("USD") || raw.startsWith("EUR"))
        ) {
            val cur = raw.substring(3)
            return SymbolSpec(
                id = raw,
                tv = listOf("OANDA:$raw", "FX:$raw"),
                yf = "$raw=X",
                name = "${raw.substring(0, 3)} / $cur",
                cur = cur
            )
        }
        if (Regex("^[A-Z]{2,5}USD$").matches(raw)) {
            val coin = raw.dropLast(3)
            return SymbolSpec(
                id = raw,
                tv = listOf("COINBASE:$raw", "BITSTAMP:$raw"),
                yf = "$coin-USD",
                cbProduct = "$coin-USD",
                name = "$coin / USD",
                cur = "USD"
            )
        }

        val isIdx = YF_INDEX_ALIAS.containsKey(raw)
        return SymbolSpec(
            id = raw,
            tv = listOf("NASDAQ:$raw", "NYSE:$raw", "AMEX:$raw", "SP:$raw", "TVC:$raw"),
            yf = YF_INDEX_ALIAS[raw] ?: raw,
            yfAlt = "^$raw",
            isUsEquity = !isIdx,
            cur = "USD"
        )
    }

    /**
     * Fetches 0-second real-time TSE / Nikkei / TOPIX quotes from Yahoo! Finance Japan,
     * falling back to Kabutan 0-delay static HTML for 4-char TSE stocks.
     */
    private fun fetchJpEquityRealtime(yjCode: String): QuoteTick? {
        fetchYahooJapanRealtime(yjCode)?.let { return it }
        if (yjCode.endsWith(".T")) {
            val code = yjCode.removeSuffix(".T")
            if (Regex("^[0-9][0-9A-Z]{3}$").matches(code)) {
                fetchKabutanRealtime(code)?.let { return it }
            }
        }
        return null
    }

    private fun extractJpField(board: JSONObject, vararg keys: String): Double? {
        for (k in keys) {
            if (!board.has(k) || board.isNull(k)) continue
            val obj = board.optJSONObject(k)
            if (obj != null) {
                parseJpNum(obj.optString("value", ""))?.let { return it }
            }
            val v = board.optDouble(k, Double.NaN)
            if (v.isFinite()) return v
            parseJpNum(board.optString(k, ""))?.let { return it }
        }
        return null
    }

    private fun fetchYahooJapanRealtime(yjCode: String): QuoteTick? {
        val url = "https://finance.yahoo.co.jp/quote/$yjCode"
        val html = httpGetString(
            url,
            maxBytes = 786432,
            timeoutMs = 8000,
            extraHeaders = mapOf(
                "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Referer" to "https://finance.yahoo.co.jp/"
            )
        ) ?: return null

        val stateJsonStr = extractJsonObjectAfter(html, "window.__PRELOADED_STATE__")
        if (stateJsonStr != null) {
            try {
                val root = JSONObject(stateJsonStr)
                val candidates = ArrayList<JSONObject>()

                root.optJSONObject("mainStocksPriceBoard")?.optJSONObject("priceBoard")?.let { candidates.add(it) }
                root.optJSONObject("mainDomesticIndexPriceBoard")?.let { dom ->
                    dom.optJSONObject("indexPrices")?.let { candidates.add(it) }
                    dom.optJSONObject("priceBoard")?.let { candidates.add(it) }
                    candidates.add(dom)
                }
                root.optJSONObject("mainEtfPriceBoard")?.optJSONObject("priceBoard")?.let { candidates.add(it) }
                collectPriceBoardsRecursive(root, candidates, 0)

                val prevDetail = root.optJSONObject("mainStocksDetail")
                    ?.optJSONObject("detail")
                    ?.optJSONObject("previousPrice")
                    ?.let { parseJpNum(it.optString("value", "")) }

                for (board in candidates) {
                    val livePrice = extractJpField(board, "price", "realTimePrice", "savePrice") ?: prevDetail
                    if (livePrice != null && livePrice.isFinite() && livePrice > 0.0) {
                        val prev = extractJpField(board, "savePrice", "previousPrice") ?: prevDetail
                        val chg = extractJpField(board, "priceChange", "changePrice")
                            ?: (if (prev != null) livePrice - prev else 0.0)
                        val pct = extractJpField(board, "priceChangeRate", "changePriceRate")
                            ?: (if (prev != null && prev != 0.0) (chg / prev) * 100.0 else 0.0)
                        val rawName = board.optString("name", "")
                            .ifEmpty { board.optString("stockName", "") }
                            .ifEmpty { board.optString("indexName", "") }

                        return QuoteTick(
                            name = rawName,
                            price = livePrice,
                            chg = chg,
                            pct = pct,
                            prevClose = prev ?: (livePrice - chg),
                            cur = "JPY",
                            src = "YJ-RT",
                            sess = "RT"
                        )
                    }
                }
            } catch (_: Exception) {
            }
        }

        // Primary Next.js SSR _CommonPriceBoard HTML parser (Yahoo! Finance Japan post-2026 layout)
        val boardPrice = Regex("CommonPriceBoard__price_[^\"]*\"[^>]*>[\\s\\S]{0,400}?StyledNumber__value[^\"]*\"[^>]*>([^<]+)<")
            .find(html)?.groupValues?.getOrNull(1)?.let { parseJpNum(it) }
        if (boardPrice != null && boardPrice.isFinite() && boardPrice > 0.0) {
            val boardChg = Regex("CommonPriceBoard__priceChange_[^\"]*\"[^>]*>[\\s\\S]{0,400}?StyledNumber__value[^\"]*\"[^>]*>([^<]+)<")
                .find(html)?.groupValues?.getOrNull(1)?.let { parseJpNum(it) }
            val boardPct = (Regex("CommonPriceBoard__priceChangeRateValue_[^\"]*\"[^>]*>([^<]+)<")
                .find(html)?.groupValues?.getOrNull(1)
                ?: Regex("CommonPriceBoard__priceChangeRate_[^\"]*\"[^>]*>[\\s\\S]{0,400}?StyledNumber__value[^\"]*\"[^>]*>([^<]+)<")
                    .find(html)?.groupValues?.getOrNull(1))
                ?.let { parseJpNum(it) }

            val prevLabel = Regex("前日終値[\\s\\S]{0,250}?StyledNumber__value[^\"]*\"[^>]*>([^<]+)<")
                .find(html)?.groupValues?.getOrNull(1)?.let { parseJpNum(it) }

            if (boardChg != null || boardPct != null || prevLabel != null) {
                val prevClose = when {
                    boardChg != null -> boardPrice - boardChg
                    prevLabel != null && prevLabel > 0.0 -> prevLabel
                    boardPct != null && boardPct != -100.0 -> boardPrice / (1.0 + boardPct / 100.0)
                    else -> null
                }
                val effChg = boardChg ?: (if (prevClose != null) boardPrice - prevClose else 0.0)
                val effPct = boardPct ?: (if (prevClose != null && prevClose != 0.0) (effChg / prevClose) * 100.0 else 0.0)
                val rawH1 = Regex("<h1[^>]*>(.*?)</h1>", RegexOption.DOT_MATCHES_ALL)
                    .find(html)?.groupValues?.getOrNull(1)
                    ?.replace(Regex("<[^>]+>"), "")
                    ?.replace(Regex("の(株価|指数情報|基準価額).*$"), "")
                    ?.trim() ?: ""
                return QuoteTick(
                    name = rawH1,
                    price = boardPrice,
                    chg = effChg,
                    pct = effPct,
                    prevClose = prevClose ?: (boardPrice - effChg),
                    cur = "JPY",
                    src = "YJ-RT",
                    sess = "RT"
                )
            }
        }

        // Fallback: extract first 3 StyledNumber__value spans (price, chg, pct) only if all 3 parse cleanly
        val snVals = Regex("class=\"[^\"]*StyledNumber__value[^\"]*\"[^>]*>([^<]+)<")
            .findAll(html)
            .take(3)
            .mapNotNull { parseJpNum(it.groupValues.getOrNull(1)) }
            .toList()
        if (snVals.size >= 3 && snVals[0].isFinite() && snVals[0] > 0.0 && snVals[1].isFinite() && snVals[2].isFinite()) {
            return QuoteTick(
                name = "",
                price = snVals[0],
                chg = snVals[1],
                pct = snVals[2],
                prevClose = snVals[0] - snVals[1],
                cur = "JPY",
                src = "YJ-RT",
                sess = "RT"
            )
        }
        return null
    }

    private fun fetchKabutanRealtime(code: String): QuoteTick? {
        val url = "https://kabutan.jp/stock/?code=$code"
        val html = httpGetString(
            url,
            maxBytes = 393216,
            timeoutMs = 7000,
            extraHeaders = mapOf(
                "Accept" to "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Referer" to "https://kabutan.jp/"
            )
        ) ?: return null

        val priceStr = Regex("<span class=\"kabuka\">([0-9,]+(?:\\.[0-9]+)?)円</span>")
            .find(html)?.groupValues?.getOrNull(1)
        val livePrice = parseJpNum(priceStr) ?: return null
        if (!livePrice.isFinite() || livePrice <= 0.0) return null

        val chgMatch = Regex("前日比</dt>\\s*<dd[^>]*>\\s*<span[^>]*>([+\\-−]?[0-9,]+(?:\\.[0-9]+)?)</span>")
            .find(html)?.groupValues?.getOrNull(1)
        val pctMatch = (Regex("前日比</dt>[\\s\\S]{0,160}?<dd[^>]*>\\s*<span[^>]*>([+\\-−]?[0-9,]+(?:\\.[0-9]+)?)</span>\\s*%")
            .find(html)?.groupValues?.getOrNull(1)
            ?: Regex("前日比</dt>[\\s\\S]{0,200}?\\(([+\\-−]?[0-9,]+(?:\\.[0-9]+)?)%\\)")
                .find(html)?.groupValues?.getOrNull(1))
        val chg = parseJpNum(chgMatch) ?: 0.0
        val prev = livePrice - chg
        val pct = parseJpNum(pctMatch) ?: (if (prev > 0.0) (chg / prev) * 100.0 else 0.0)

        val nameMatch = Regex("<div class=\"si_i1_1\">\\s*<h2[^>]*>([\\s\\S]*?)</h2>")
            .find(html)?.groupValues?.getOrNull(1)
            ?.replace(Regex("<[^>]+>"), " ")
            ?.replace(Regex("\\s+"), " ")
            ?.replace(Regex("^[0-9][0-9A-Z]{3}\\s+"), "")
            ?.trim() ?: ""

        return QuoteTick(
            name = nameMatch,
            price = livePrice,
            chg = chg,
            pct = pct,
            prevClose = prev,
            cur = "JPY",
            src = "KB-RT",
            sess = "RT"
        )
    }

    private fun collectPriceBoardsRecursive(obj: JSONObject, out: MutableList<JSONObject>, depth: Int) {
        if (depth > 3) return
        val keys = obj.keys()
        while (keys.hasNext()) {
            val k = keys.next()
            val child = obj.optJSONObject(k) ?: continue
            if (child.has("price") && (child.has("priceChange") || child.has("changePrice") || child.has("savePrice"))) {
                out.add(child)
            } else if (k.contains("Price", ignoreCase = true) || k.contains("Board", ignoreCase = true) || k.contains("Index", ignoreCase = true)) {
                collectPriceBoardsRecursive(child, out, depth + 1)
            }
        }
    }

    private fun extractJsonObjectAfter(text: String, marker: String): String? {
        val mIdx = text.indexOf(marker)
        if (mIdx < 0) return null
        val start = text.indexOf('{', mIdx + marker.length)
        if (start < 0) return null

        var depth = 0
        var inStr = false
        var escape = false
        val n = text.length
        for (i in start until n) {
            val c = text[i]
            if (inStr) {
                if (escape) {
                    escape = false
                } else if (c == '\\') {
                    escape = true
                } else if (c == '"') {
                    inStr = false
                }
            } else {
                when (c) {
                    '"' -> inStr = true
                    '{' -> depth++
                    '}' -> {
                        depth--
                        if (depth == 0) {
                            return text.substring(start, i + 1)
                        }
                    }
                }
            }
        }
        return null
    }

    /**
     * Fetches 24/7 real-time spot price & 24h change from Coinbase Exchange public API.
     */
    private fun fetchCoinbaseRealtime(product: String): QuoteTick? {
        val raw = httpGetString("https://api.exchange.coinbase.com/products/$product/stats", maxBytes = 16384, timeoutMs = 6000)
            ?: return null
        return try {
            val obj = JSONObject(raw)
            val last = obj.optString("last", "").toDoubleOrNull() ?: return null
            val open = obj.optString("open", "").toDoubleOrNull()
            val chg = if (open != null) last - open else 0.0
            val pct = if (open != null && open != 0.0) (chg / open) * 100.0 else 0.0
            QuoteTick(
                name = product.replace("-", " / "),
                price = last,
                chg = chg,
                pct = pct,
                prevClose = open,
                cur = "USD",
                src = "CB-RT",
                sess = "24H"
            )
        } catch (_: Exception) {
            null
        }
    }

    /**
     * REST fallback via TradingView `/global/scan` using strictly valid global columns + Origin header.
     */
    private fun fetchTradingViewScannerRest(tickers: Collection<String>): Map<String, QuoteTick> {
        val out = HashMap<String, QuoteTick>()
        if (tickers.isEmpty()) return out

        val payload = JSONObject().apply {
            put("symbols", JSONObject().apply {
                put("tickers", JSONArray(tickers.toList()))
                put("query", JSONObject().put("types", JSONArray()))
            })
            put("columns", JSONArray(listOf(
                "name",
                "description",
                "close",
                "change",
                "change_abs",
                "currency",
                "update_mode",
                "premarket_close",
                "premarket_change",
                "premarket_change_abs",
                "postmarket_close",
                "postmarket_change",
                "postmarket_change_abs"
            )))
        }.toString().toByteArray(Charsets.UTF_8)

        val conn = (URL("https://scanner.tradingview.com/global/scan").openConnection() as HttpURLConnection).apply {
            requestMethod = "POST"
            connectTimeout = 5000
            readTimeout = 7000
            doOutput = true
            useCaches = false
            setRequestProperty("Content-Type", "application/json; charset=utf-8")
            setRequestProperty("Accept-Encoding", "gzip")
            setRequestProperty("Origin", "https://www.tradingview.com")
            setRequestProperty("Referer", "https://www.tradingview.com/")
            setRequestProperty("User-Agent", UA_BROWSER)
        }

        try {
            conn.setFixedLengthStreamingMode(payload.size)
            conn.outputStream.use { it.write(payload) }
            if (conn.responseCode != 200) return out
            val bodyStr = readConnString(conn, 262144) ?: return out
            val dataArr = JSONObject(bodyStr).optJSONArray("data") ?: return out

            for (i in 0 until dataArr.length()) {
                val row = dataArr.optJSONObject(i) ?: continue
                val sym = row.optString("s", "").uppercase(Locale.US)
                val d = row.optJSONArray("d") ?: continue
                if (sym.isEmpty() || d.length() < 6) continue

                val regClose = d.optDouble(2)
                if (!regClose.isFinite()) continue
                val regPct = d.optDouble(3, 0.0).let { if (it.isFinite()) it else 0.0 }
                val regChg = d.optDouble(4, Double.NaN).let {
                    if (it.isFinite()) it else (regClose * regPct / (100.0 + regPct))
                }
                val cur = if (d.isNull(5)) "" else d.optString(5, "")
                val updMode = if (d.length() > 6 && !d.isNull(6)) d.optString(6, "") else ""
                val isDelayed = updMode.contains("delayed", ignoreCase = true)
                val srcLabel = classifyTvSource(sym, updMode)
                val preClose = if (d.length() > 7 && !d.isNull(7)) d.optDouble(7, Double.NaN).takeIf { it.isFinite() && it > 0.0 } else null
                val prePct = if (d.length() > 8 && !d.isNull(8)) d.optDouble(8, Double.NaN).takeIf { it.isFinite() } else null
                val preChg = if (d.length() > 9 && !d.isNull(9)) d.optDouble(9, Double.NaN).takeIf { it.isFinite() } else null
                val postClose = if (d.length() > 10 && !d.isNull(10)) d.optDouble(10, Double.NaN).takeIf { it.isFinite() && it > 0.0 } else null
                val postPct = if (d.length() > 11 && !d.isNull(11)) d.optDouble(11, Double.NaN).takeIf { it.isFinite() } else null
                val postChg = if (d.length() > 12 && !d.isNull(12)) d.optDouble(12, Double.NaN).takeIf { it.isFinite() } else null

                out[sym] = QuoteTick(
                    name = d.optString(1, "").ifEmpty { d.optString(0, sym) },
                    price = regClose,
                    chg = regChg,
                    pct = regPct,
                    prevClose = regClose - regChg,
                    cur = cur,
                    src = srcLabel,
                    sess = if (isDelayed) "" else "RT",
                    prePrice = preClose,
                    preChg = preChg ?: (if (preClose != null) preClose - regClose else null),
                    prePct = prePct ?: (if (preClose != null && regClose != 0.0) ((preClose - regClose) / regClose) * 100.0 else null),
                    preTime = if (preClose != null) 1L else 0L,
                    postPrice = postClose,
                    postChg = postChg ?: (if (postClose != null) postClose - regClose else null),
                    postPct = postPct ?: (if (postClose != null && regClose != 0.0) ((postClose - regClose) / regClose) * 100.0 else null),
                    postTime = if (postClose != null) 1L else 0L
                )
            }
        } catch (_: Exception) {
        } finally {
            conn.disconnect()
        }
        return out
    }

    /**
     * Fetches 1-minute real-time chart + US Pre/Post market metadata from Yahoo Finance v8 API.
     */
    private fun fetchYahooGlobalChart(symbol: String, range: String, includePrePost: Boolean): ChartResult? {
        val interval = when (range) {
            "1d" -> "1m"
            "5d" -> "15m"
            else -> "1d"
        }
        val prePostParam = if (includePrePost && range == "1d") "&includePrePost=true" else ""
        val url = "https://query1.finance.yahoo.com/v8/finance/chart/${Uri.encode(symbol)}" +
            "?range=${Uri.encode(range)}&interval=$interval$prePostParam"

        val raw = httpGetString(url, maxBytes = 393216, timeoutMs = 8000) ?: return null
        return try {
            val result = JSONObject(raw)
                .optJSONObject("chart")
                ?.optJSONArray("result")
                ?.optJSONObject(0) ?: return null

            val meta = result.optJSONObject("meta") ?: return null
            val regPrice = meta.optDouble("regularMarketPrice", Double.NaN).takeIf { it.isFinite() }
            val prevClose = (meta.optDouble("chartPreviousClose", Double.NaN).takeIf { it.isFinite() })
                ?: (meta.optDouble("previousClose", Double.NaN).takeIf { it.isFinite() })

            val chg = if (regPrice != null && prevClose != null) regPrice - prevClose else 0.0
            val pct = if (regPrice != null && prevClose != null && prevClose != 0.0) (chg / prevClose) * 100.0 else 0.0

            val pts = ArrayList<Double>()
            val tsArr = result.optJSONArray("timestamp")
            val closeArr = result.optJSONObject("indicators")
                ?.optJSONArray("quote")
                ?.optJSONObject(0)
                ?.optJSONArray("close")

            if (closeArr != null) {
                for (i in 0 until closeArr.length()) {
                    if (!closeArr.isNull(i)) {
                        val v = closeArr.optDouble(i, Double.NaN)
                        if (v.isFinite()) pts.add(roundSmartVal(v))
                    }
                }
            }

            var barPrePrice: Double? = null
            var barPreTime = 0L
            var barPostPrice: Double? = null
            var barPostTime = 0L
            if (includePrePost && range == "1d" && tsArr != null && closeArr != null) {
                val ctp = meta.optJSONObject("currentTradingPeriod")
                val preStart = ctp?.optJSONObject("pre")?.optLong("start", 0L) ?: 0L
                val regObj = ctp?.optJSONObject("regular")
                val regStart = regObj?.optLong("start", 0L) ?: 0L
                val regEnd = regObj?.optLong("end", 0L) ?: 0L
                val postStart = ctp?.optJSONObject("post")?.optLong("start", 0L) ?: 0L

                val nBars = minOf(tsArr.length(), closeArr.length())
                for (i in (nBars - 1) downTo 0) {
                    if (closeArr.isNull(i)) continue
                    val cv = closeArr.optDouble(i, Double.NaN)
                    if (!cv.isFinite() || cv <= 0.0) continue
                    val ts = tsArr.optLong(i, 0L)
                    if (ts <= 0L) continue
                    if (barPostPrice == null && postStart > 0L && ts >= postStart && ts >= regEnd) {
                        barPostPrice = cv
                        barPostTime = ts
                    } else if (barPrePrice == null && preStart > 0L && ts >= preStart && (regStart <= 0L || ts < regStart)) {
                        barPrePrice = cv
                        barPreTime = ts
                    }
                    if (barPostPrice != null && barPrePrice != null) break
                }
            }

            if (pts.size < 2 && range == "1d") {
                val fb = fetchYahooGlobalChart(symbol, "5d", false)
                if (fb != null && fb.pts.size >= 2) {
                    pts.clear()
                    pts.addAll(fb.pts)
                }
            }

            val metaPrePrice = meta.optDouble("preMarketPrice", Double.NaN).takeIf { it.isFinite() && it > 0.0 }
            val metaPreChg = meta.optDouble("preMarketChange", Double.NaN).takeIf { it.isFinite() }
            val metaPrePct = meta.optDouble("preMarketChangePercent", Double.NaN).takeIf { it.isFinite() }
            val metaPreTime = meta.optLong("preMarketTime", 0L)

            val metaPostPrice = meta.optDouble("postMarketPrice", Double.NaN).takeIf { it.isFinite() && it > 0.0 }
            val metaPostChg = meta.optDouble("postMarketChange", Double.NaN).takeIf { it.isFinite() }
            val metaPostPct = meta.optDouble("postMarketChangePercent", Double.NaN).takeIf { it.isFinite() }
            val metaPostTime = meta.optLong("postMarketTime", 0L)
            val regTime = meta.optLong("regularMarketTime", 0L)

            val preTime = if (barPrePrice != null && barPreTime >= metaPreTime) barPreTime else metaPreTime
            val prePrice = if (barPrePrice != null && barPreTime >= metaPreTime) barPrePrice else metaPrePrice
            val preChg = if (barPrePrice != null && barPreTime > metaPreTime && regPrice != null) (barPrePrice - regPrice) else metaPreChg
            val prePct = if (barPrePrice != null && barPreTime > metaPreTime && regPrice != null && regPrice != 0.0) (((barPrePrice - regPrice) / regPrice) * 100.0) else metaPrePct

            val postTime = if (barPostPrice != null && barPostTime >= metaPostTime) barPostTime else metaPostTime
            val postPrice = if (barPostPrice != null && barPostTime >= metaPostTime) barPostPrice else metaPostPrice
            val postChg = if (barPostPrice != null && barPostTime > metaPostTime && regPrice != null) (barPostPrice - regPrice) else metaPostChg
            val postPct = if (barPostPrice != null && barPostTime > metaPostTime && regPrice != null && regPrice != 0.0) (((barPostPrice - regPrice) / regPrice) * 100.0) else metaPostPct

            ChartResult(
                name = meta.optString("shortName", "").ifEmpty { meta.optString("longName", symbol) },
                price = regPrice,
                prevClose = prevClose,
                chg = chg,
                pct = pct,
                cur = meta.optString("currency", ""),
                pts = pts,
                prePrice = prePrice,
                preChg = preChg,
                prePct = prePct,
                preTime = preTime,
                postPrice = postPrice,
                postChg = postChg,
                postPct = postPct,
                postTime = postTime,
                regTime = regTime
            )
        } catch (_: Exception) {
            null
        }
    }

    private fun httpGetString(
        urlStr: String,
        maxBytes: Int,
        timeoutMs: Int,
        extraHeaders: Map<String, String> = emptyMap()
    ): String? {
        val conn = (URL(urlStr).openConnection() as HttpURLConnection).apply {
            instanceFollowRedirects = true
            requestMethod = "GET"
            connectTimeout = (timeoutMs / 2).coerceAtLeast(3500)
            readTimeout = timeoutMs
            useCaches = false
            setRequestProperty("Accept-Encoding", "gzip")
            setRequestProperty("Accept-Language", "ja-JP,ja;q=0.9,en-US;q=0.8")
            setRequestProperty("User-Agent", UA_BROWSER)
            for ((hk, hv) in extraHeaders) {
                setRequestProperty(hk, hv)
            }
        }
        return try {
            if (conn.responseCode != 200) null else readConnString(conn, maxBytes)
        } catch (_: Exception) {
            null
        } finally {
            conn.disconnect()
        }
    }

    private fun readConnString(conn: HttpURLConnection, maxBytes: Int): String? {
        val rawStream: InputStream = conn.inputStream ?: return null
        val enc = conn.contentEncoding?.lowercase(Locale.US) ?: ""
        val decoded = if (enc.contains("gzip")) GZIPInputStream(rawStream) else rawStream
        val bytes = decoded.use { ins ->
            val bos = ByteArrayOutputStream(8192)
            val buf = ByteArray(4096)
            var total = 0
            while (total < maxBytes) {
                val n = ins.read(buf, 0, (maxBytes - total).coerceAtMost(buf.size))
                if (n < 0) break
                if (n > 0) {
                    bos.write(buf, 0, n)
                    total += n
                }
            }
            bos.toByteArray()
        }
        return bytes.toString(Charsets.UTF_8)
    }

    private fun parseJpNum(s: String?): Double? {
        if (s == null) return null
        val cleaned = s
            .replace("\u2212", "-")
            .replace("\uFF0D", "-")
            .replace("\uFF0B", "+")
            .replace("\uFF05", "%")
            .replace("\uFF0C", ",")
            .replace(",", "")
            .replace("+", "")
            .replace("%", "")
            .replace("円", "")
            .replace(Regex("\\s+"), "")
            .trim()
        if (cleaned.isEmpty() || cleaned == "---" || cleaned == "--" || cleaned == "-") return null
        return cleaned.toDoubleOrNull()
    }

    private fun cleanAsciiSafeName(raw: String, fallback: String): String {
        val trimmed = raw.replace(Regex("\\s+"), " ")
            .replace("(株)", "")
            .replace("株式会社", "")
            .trim()
        if (trimmed.isEmpty()) return fallback
        return if (trimmed.length > 22) trimmed.substring(0, 22) else trimmed
    }

    private fun validateRange(r: String): String {
        return if (r == "5d" || r == "1mo" || r == "3mo") r else "1d"
    }

    private fun downsample(arr: List<Double>, maxPts: Int): List<Double> {
        if (arr.size <= maxPts) return arr
        val out = ArrayList<Double>(maxPts)
        val step = (arr.size - 1).toDouble() / (maxPts - 1).toDouble()
        for (i in 0 until maxPts) {
            out.add(arr[(i * step).roundToInt().coerceIn(0, arr.size - 1)])
        }
        return out
    }

    private fun roundSmartVal(v: Double): Double {
        val a = abs(v)
        return when {
            a >= 1000.0 -> (v * 10.0).roundToInt() / 10.0
            a >= 10.0 -> (v * 100.0).roundToInt() / 100.0
            else -> (v * 1000.0).roundToInt() / 1000.0
        }
    }

    private fun JSONObject.putRoundSmart(key: String, v: Double?) {
        if (v == null || !v.isFinite()) {
            put(key, JSONObject.NULL)
        } else {
            put(key, roundSmartVal(v))
        }
    }

    private fun JSONObject.putRoundFixed(key: String, v: Double?, digits: Int) {
        if (v == null || !v.isFinite()) {
            put(key, JSONObject.NULL)
        } else {
            val f = 10.0.pow(digits.toDouble())
            put(key, (v * f).roundToInt() / f)
        }
    }

    private fun wrapPayload(rawBytes: ByteArray, wantZlib: Boolean, hostSummary: String): HttpProxyEngine.ProxyResponse {
        if (wantZlib && rawBytes.size >= 140) {
            val compressed = HttpProxyEngine.compressZlib(rawBytes)
            if (compressed.size + 8 < rawBytes.size) {
                return HttpProxyEngine.ProxyResponse(
                    httpStatus = 200,
                    payload = compressed,
                    rawLength = rawBytes.size,
                    isZlib = true,
                    isError = false,
                    hostSummary = hostSummary
                )
            }
        }
        return HttpProxyEngine.ProxyResponse(
            httpStatus = 200,
            payload = rawBytes,
            rawLength = rawBytes.size,
            isZlib = false,
            isError = false,
            hostSummary = hostSummary
        )
    }

    private fun errorJson(msg: String): HttpProxyEngine.ProxyResponse {
        val bytes = JSONObject().apply {
            put("ok", false)
            put("ver", ENGINE_VER)
            put("error", msg)
        }.toString().toByteArray(Charsets.UTF_8)
        return HttpProxyEngine.ProxyResponse(
            httpStatus = 200,
            payload = bytes,
            rawLength = bytes.size,
            isZlib = false,
            isError = false,
            hostSummary = "rt-stock(err)"
        )
    }
}
