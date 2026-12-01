package com.x4tether.bridge

import android.net.Uri
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayOutputStream
import java.io.InputStream
import java.net.HttpURLConnection
import java.net.URL
import java.text.SimpleDateFormat
import java.util.Calendar
import java.util.Locale
import java.util.TimeZone
import java.util.concurrent.ConcurrentHashMap
import java.util.zip.GZIPInputStream

/**
 * Japan Transit Route Engine v1.4 (`https://x4local.transit/search?...`) running on the smartphone.
 *
 * Features:
 *  - Zero API-key route search via Yahoo! Transit Japan (`transit.yahoo.co.jp`)
 *  - Grouped through-fare (`fareSections`) vs split-section fares + separated express/seat surcharges (`expSections`)
 *  - Commuter Pass (`定期区間`) registration & automatic fare deduction (`0円 [定期区間]` + boundary `乗越精算`)
 *  - Nationwide live station candidate suggest (`/suggest`) & commuter pass station resolver (`/pass_stations`)
 */
object TransitRouteEngine {

    private const val ENGINE_VER = "1.4"
    private const val CACHE_TTL_MS = 15_000L
    private const val SUGGEST_TTL_MS = 300_000L
    private const val PASS_TTL_MS = 86_400_000L
    private const val SUBFARE_TTL_MS = 21_600_000L
    private const val UA_DESKTOP =
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"

    private val microCache = ConcurrentHashMap<String, CachedEntry>()
    private val suggestCache = ConcurrentHashMap<String, CachedEntry>()
    private val passStationCache = ConcurrentHashMap<String, CachedPassStations>()
    private val subFareCache = ConcurrentHashMap<String, CachedSubFare>()

    private data class CachedEntry(val tsMs: Long, val bytes: ByteArray)
    private data class CachedPassStations(val tsMs: Long, val ordered: List<String>, val normSet: Set<String>)
    private data class CachedSubFare(val tsMs: Long, val yen: Int)

    private data class FareSection(
        val from: String,
        val to: String,
        val price: String,
        val yen: Int,
        val isThrough: Boolean = false,
        val cashOnly: Boolean = false,
        val isTeiki: Boolean = false,
        val isAdjust: Boolean = false,
        val origPrice: String = "",
        val stations: List<String> = emptyList()
    )

    private data class ExpSection(
        val from: String,
        val to: String,
        val type: String,
        val price: String,
        val yen: Int
    )

    private data class LegItem(
        val from: String,
        val to: String,
        val dep: String,
        val arr: String,
        val line: String,
        val depTrack: String = "",
        val arrTrack: String = "",
        val pos: String = "",
        val stops: String = "",
        val stopList: List<String> = emptyList(),
        val warn: String = "",
        val firstStation: Boolean = false
    )

    private data class RouteItem(
        val no: Int,
        val dep: String,
        val arr: String,
        val dur: String,
        val durMin: Int,
        val timeOnBoard: String = "",
        val distance: String = "",
        val fare: String,
        val fareYen: Int,
        val origFare: String = "",
        val passApplied: Boolean = false,
        val baseFare: String = "",
        val expFare: String = "",
        val ticketType: String = "ic",
        val transfers: Int,
        val flags: MutableList<String>,
        val fareSections: List<FareSection> = emptyList(),
        val expSections: List<ExpSection> = emptyList(),
        val legs: List<LegItem>
    )

    private class FareGroupBuilder(
        val key: String,
        val from: String,
        var to: String,
        var yen: Int,
        var cashOnly: Boolean,
        var trainLegCount: Int,
        val stations: MutableList<String>
    )

    private class ExpGroupBuilder(
        val from: String,
        var to: String,
        val type: String,
        val yen: Int
    )

    private val STATION_ROMAJI_ALIASES: Map<String, String> = mapOf(
        "tokyo" to "東京",
        "toukyou" to "東京",
        "yokohama" to "横浜",
        "shinyokohama" to "新横浜",
        "shinjuku" to "新宿",
        "shibuya" to "渋谷",
        "shinagawa" to "品川",
        "ikebukuro" to "池袋",
        "ueno" to "上野",
        "akihabara" to "秋葉原",
        "otemachi" to "大手町",
        "ootemachi" to "大手町",
        "shimbashi" to "新橋",
        "shinbashi" to "新橋",
        "yurakucho" to "有楽町",
        "ginza" to "銀座",
        "ebisu" to "恵比寿",
        "meguro" to "目黒",
        "gotanda" to "五反田",
        "osaki" to "大崎",
        "oosaki" to "大崎",
        "tamachi" to "田町",
        "hamamatsucho" to "浜松町",
        "kanda" to "神田",
        "ochanomizu" to "御茶ノ水",
        "iidabashi" to "飯田橋",
        "ichigaya" to "市ケ谷",
        "yotsuya" to "四ツ谷",
        "nakano" to "中野",
        "kichijoji" to "吉祥寺",
        "tachikawa" to "立川",
        "hachioji" to "八王子",
        "machida" to "町田",
        "musashikosugi" to "武蔵小杉",
        "kawasaki" to "川崎",
        "sakuragicho" to "桜木町",
        "kannai" to "関内",
        "minatomirai" to "みなとみらい",
        "ofuna" to "大船",
        "oofuna" to "大船",
        "fujisawa" to "藤沢",
        "kamakura" to "鎌倉",
        "odawara" to "小田原",
        "atami" to "熱海",
        "omiya" to "大宮",
        "oomiya" to "大宮",
        "urawa" to "浦和",
        "chiba" to "千葉",
        "funabashi" to "船橋",
        "kashiwa" to "柏",
        "maiama" to "舞浜",
        "maihama" to "舞浜",
        "haneda" to "羽田空港第1・第2ターミナル",
        "narita" to "成田空港",
        "nagoya" to "名古屋",
        "kyoto" to "京都",
        "kyouto" to "京都",
        "osaka" to "大阪",
        "oosaka" to "大阪",
        "shinosaka" to "新大阪",
        "umeda" to "大阪梅田",
        "namba" to "難波",
        "nanba" to "難波",
        "tennoji" to "天王寺",
        "kobe" to "神戸",
        "koube" to "神戸",
        "sannomiya" to "三ノ宮",
        "hakata" to "博多",
        "fukuoka" to "博多",
        "sapporo" to "札幌",
        "sendai" to "仙台",
        "hiroshima" to "広島"
    )

    fun executeLocalTransitUrl(
        urlStr: String,
        wantZlib: Boolean,
        isCancelled: () -> Boolean = { false }
    ): HttpProxyEngine.ProxyResponse {
        return try {
            val uri = Uri.parse(urlStr)
            val path = uri.path ?: ""
            val action = uri.getQueryParameter("action") ?: ""
            if (path.startsWith("/suggest", ignoreCase = true) || action == "suggest") {
                return executeSuggest(uri, wantZlib, isCancelled)
            }
            if (path.startsWith("/pass_stations", ignoreCase = true) || action == "pass_stations") {
                return executePassStations(uri, wantZlib, isCancelled)
            }

            val rawFrom = (uri.getQueryParameter("from") ?: "").trim()
            val rawTo = (uri.getQueryParameter("to") ?: "").trim()
            if (rawFrom.isEmpty() || rawTo.isEmpty()) {
                return errorJson("出発駅と到着駅を指定してください")
            }

            val qFrom = normalizeStationQuery(rawFrom)
            val qTo = normalizeStationQuery(rawTo)

            val jst = TimeZone.getTimeZone("Asia/Tokyo")
            val cal = Calendar.getInstance(jst)
            val year = uri.getQueryParameter("y")?.toIntOrNull() ?: cal.get(Calendar.YEAR)
            val month = uri.getQueryParameter("m")?.toIntOrNull() ?: (cal.get(Calendar.MONTH) + 1)
            val day = uri.getQueryParameter("d")?.toIntOrNull() ?: cal.get(Calendar.DAY_OF_MONTH)
            val hour = uri.getQueryParameter("hh")?.toIntOrNull() ?: cal.get(Calendar.HOUR_OF_DAY)
            val minute = uri.getQueryParameter("mm")?.toIntOrNull() ?: cal.get(Calendar.MINUTE)

            val searchType = (uri.getQueryParameter("type") ?: "1").let {
                if (it in listOf("1", "2", "3", "4", "5")) it else "1"
            }
            val sortCode = (uri.getQueryParameter("s") ?: "0").let {
                if (it in listOf("0", "1", "2")) it else "0"
            }
            val ticket = if (uri.getQueryParameter("ticket") == "normal") "normal" else "ic"
            val useExpress = uri.getQueryParameter("exp") != "0"
            val expKind = (uri.getQueryParameter("expkind") ?: "1").let {
                if (it in listOf("1", "2", "3")) it else "1"
            }
            val walkSpeed = (uri.getQueryParameter("ws") ?: "3").let {
                if (it in listOf("1", "2", "3", "4")) it else "3"
            }
            val rawPass = (uri.getQueryParameter("pass") ?: "").trim()

            val cacheKey = "$qFrom|$qTo|$year-$month-$day|$hour:$minute|$searchType|$sortCode|$ticket|$useExpress|$expKind|$walkSpeed|$rawPass"
            val nowMs = System.currentTimeMillis()
            val cached = microCache[cacheKey]
            if (cached != null && (nowMs - cached.tsMs) in 0..CACHE_TTL_MS) {
                return wrapPayload(cached.bytes, wantZlib, "transit(cached)")
            }

            if (isCancelled()) return errorJson("cancelled")

            val queryQs = buildYahooQuery(qFrom, qTo, year, month, day, hour, minute, searchType, sortCode, ticket, useExpress, expKind, walkSpeed)
            val resultHtml = httpGet("https://transit.yahoo.co.jp/search/result?$queryQs", 524288, 12000)
                ?: return errorJson("乗換サーバーに接続できませんでした")

            if (isCancelled()) return errorJson("cancelled")

            var parsedFrom = qFrom
            var parsedTo = qTo
            val rawRoutes = ArrayList<RouteItem>()
            val fromCands = ArrayList<String>()
            val toCands = ArrayList<String>()

            // 1. Try Next.js __NEXT_DATA__ structured JSON
            val nextJsonStr = extractTagInnerById(resultHtml, "__NEXT_DATA__")
            if (nextJsonStr != null) {
                try {
                    val root = JSONObject(nextJsonStr)
                    val pageProps = root.optJSONObject("props")?.optJSONObject("pageProps")
                    if (pageProps != null) {
                        val parsed = parseNextDataRoutes(pageProps, ticket)
                        rawRoutes.addAll(parsed)
                        if (rawRoutes.isEmpty()) {
                            collectStationCandidates(pageProps, fromCands, toCands)
                        }
                    }
                } catch (_: Exception) {
                }
            }

            // 2. Fallback to HTML route01..route05 parser
            if (rawRoutes.isEmpty()) {
                rawRoutes.addAll(parseHtmlRoutes(resultHtml, ticket))
            }
            if (rawRoutes.isEmpty() && fromCands.isEmpty() && toCands.isEmpty()) {
                parseHtmlCandidates(resultHtml, fromCands, toCands)
            }
            if (rawRoutes.isEmpty() && fromCands.isEmpty() && toCands.isEmpty() && !isCancelled()) {
                val printHtml = httpGet("https://transit.yahoo.co.jp/search/print?$queryQs", 393216, 10000)
                if (printHtml != null) {
                    rawRoutes.addAll(parseHtmlRoutes(printHtml, ticket))
                }
            }

            // 3. Apply registered Commuter Pass (定期区間) deduction if provided
            var routes: List<RouteItem> = rawRoutes
            if (routes.isNotEmpty() && rawPass.isNotEmpty() && !isCancelled()) {
                val passResolved = resolvePassStations(rawPass, isCancelled)
                if (passResolved.normSet.size >= 2) {
                    val budget = intArrayOf(3) // max 3 live sub-fare HTTP lookups per search
                    val adjusted = routes.map { r ->
                        applyCommuterPassToRoute(r, passResolved.normSet, ticket, budget, isCancelled)
                    }
                    routes = if (sortCode == "1") {
                        val sorted = adjusted.sortedWith(compareBy<RouteItem> { it.fareYen }.thenBy { it.durMin })
                        sorted.mapIndexed { i, rt -> rt.copy(no = i + 1) }
                    } else {
                        adjusted
                    }
                    refreshCheapFlagAfterPass(routes)
                }
            }

            if (routes.isNotEmpty()) {
                val firstLegs = routes[0].legs
                if (firstLegs.isNotEmpty()) {
                    if (firstLegs.first().from.isNotEmpty()) parsedFrom = firstLegs.first().from
                    if (firstLegs.last().to.isNotEmpty()) parsedTo = firstLegs.last().to
                }
                enrichAutoFlags(routes)
            }

            val typeLabel = when (searchType) {
                "4" -> "到着"
                "3" -> "始発"
                "2" -> "終電"
                else -> "出発"
            }
            val queryTimeStr = if (searchType == "3" || searchType == "2") {
                String.format(Locale.US, "%02d/%02d %s", month, day, typeLabel)
            } else {
                String.format(Locale.US, "%02d/%02d %02d:%02d %s", month, day, hour, minute, typeLabel)
            }
            val fmtNow = SimpleDateFormat("HH:mm", Locale.US).apply { timeZone = jst }.format(cal.time)

            val routesJson = JSONArray()
            for (r in routes.take(5)) {
                val legsJson = JSONArray()
                for (lg in r.legs) {
                    legsJson.put(JSONObject().apply {
                        put("from", lg.from)
                        put("to", lg.to)
                        put("dep", lg.dep)
                        put("arr", lg.arr)
                        put("line", lg.line)
                        if (lg.depTrack.isNotEmpty()) put("depTrack", lg.depTrack)
                        if (lg.arrTrack.isNotEmpty()) put("arrTrack", lg.arrTrack)
                        if (lg.pos.isNotEmpty()) put("pos", lg.pos)
                        if (lg.stops.isNotEmpty()) put("stops", lg.stops)
                        if (lg.stopList.isNotEmpty()) put("stopList", JSONArray(lg.stopList))
                        if (lg.warn.isNotEmpty()) put("warn", lg.warn)
                        if (lg.firstStation) put("firstStation", true)
                    })
                }
                val fSecJson = JSONArray()
                for (fs in r.fareSections) {
                    fSecJson.put(JSONObject().apply {
                        put("from", fs.from)
                        put("to", fs.to)
                        put("price", fs.price)
                        put("yen", fs.yen)
                        if (fs.isThrough) put("isThrough", true)
                        if (fs.cashOnly) put("cashOnly", true)
                        if (fs.isTeiki) put("isTeiki", true)
                        if (fs.isAdjust) put("isAdjust", true)
                        if (fs.origPrice.isNotEmpty()) put("origPrice", fs.origPrice)
                    })
                }
                val eSecJson = JSONArray()
                for (es in r.expSections) {
                    eSecJson.put(JSONObject().apply {
                        put("from", es.from)
                        put("to", es.to)
                        put("type", es.type)
                        put("price", es.price)
                        put("yen", es.yen)
                    })
                }
                routesJson.put(JSONObject().apply {
                    put("no", r.no)
                    put("dep", r.dep)
                    put("arr", r.arr)
                    put("dur", r.dur)
                    put("durMin", r.durMin)
                    if (r.timeOnBoard.isNotEmpty()) put("timeOnBoard", r.timeOnBoard)
                    if (r.distance.isNotEmpty()) put("distance", r.distance)
                    put("fare", r.fare)
                    if (r.origFare.isNotEmpty()) put("origFare", r.origFare)
                    if (r.passApplied) put("passApplied", true)
                    if (r.baseFare.isNotEmpty()) put("baseFare", r.baseFare)
                    if (r.expFare.isNotEmpty()) put("expFare", r.expFare)
                    put("ticketType", r.ticketType)
                    put("transfers", r.transfers)
                    put("flags", JSONArray(r.flags))
                    put("fareSections", fSecJson)
                    put("expSections", eSecJson)
                    put("legs", legsJson)
                })
            }

            val needPick = routes.isEmpty() && (fromCands.isNotEmpty() || toCands.isNotEmpty())
            val outObj = JSONObject().apply {
                put("ok", routes.isNotEmpty() || needPick)
                put("ver", ENGINE_VER)
                put("from", parsedFrom)
                put("to", parsedTo)
                put("queryTime", queryTimeStr)
                put("sort", sortCode)
                put("ticket", ticket)
                put("expkind", expKind)
                put("updated", fmtNow)
                put("needPick", needPick)
                if (fromCands.isNotEmpty()) put("fromCands", JSONArray(fromCands.distinct().take(8)))
                if (toCands.isNotEmpty()) put("toCands", JSONArray(toCands.distinct().take(8)))
                put("routes", routesJson)
                if (routes.isEmpty() && !needPick) {
                    put("error", "該当する経路が見つかりませんでした（駅名を確認してください）")
                }
            }

            val outBytes = outObj.toString().toByteArray(Charsets.UTF_8)
            if (routes.isNotEmpty()) {
                microCache[cacheKey] = CachedEntry(System.currentTimeMillis(), outBytes)
            }
            wrapPayload(outBytes, wantZlib, "transit(${routes.size})")
        } catch (e: Exception) {
            errorJson("${e.javaClass.simpleName}: ${e.message ?: "transit error"}")
        }
    }

    // =========================================================================
    // Commuter Pass (定期区間) Station Resolver & Fare Deduction Engine
    // =========================================================================

    private fun executePassStations(
        uri: Uri,
        wantZlib: Boolean,
        isCancelled: () -> Boolean
    ): HttpProxyEngine.ProxyResponse {
        val rawPass = (uri.getQueryParameter("pass") ?: "").trim()
        if (rawPass.isEmpty()) {
            return errorJson("定期区間を指定してください")
        }
        val resolved = resolvePassStations(rawPass, isCancelled)
        val outBytes = JSONObject().apply {
            put("ok", resolved.ordered.size >= 2)
            put("ver", ENGINE_VER)
            put("stations", JSONArray(resolved.ordered))
            if (resolved.ordered.size < 2) {
                put("error", "定期区間の駅リストを取得できませんでした")
            }
        }.toString().toByteArray(Charsets.UTF_8)
        return wrapPayload(outBytes, wantZlib, "pass(${resolved.ordered.size})")
    }

    private fun normStationKey(name: String): String {
        return cleanInline(name).replace(Regex("駅$"), "").trim()
    }

    private fun stripStopTimePrefix(rawStop: String): String {
        return rawStop.replace(Regex("^\\d{1,2}:\\d{2}\\s+"), "").trim()
    }

    private fun resolvePassStations(rawPass: String, isCancelled: () -> Boolean): CachedPassStations {
        val waypoints = rawPass.split(",", "、", ">", "→")
            .map { normalizeStationQuery(it.trim()) }
            .filter { it.isNotEmpty() }
        if (waypoints.size < 2) {
            return CachedPassStations(System.currentTimeMillis(), emptyList(), emptySet())
        }
        val key = waypoints.joinToString("|")
        val nowMs = System.currentTimeMillis()
        val cached = passStationCache[key]
        if (cached != null && (nowMs - cached.tsMs) in 0..PASS_TTL_MS) {
            return cached
        }

        val ordered = ArrayList<String>()
        val normSet = LinkedHashSet<String>()
        fun addSt(nm: String) {
            val k = normStationKey(nm)
            if (k.isNotEmpty() && normSet.add(k)) {
                ordered.add(k)
            }
        }

        for (i in 0 until waypoints.size - 1) {
            if (isCancelled()) break
            val segFrom = waypoints[i]
            val segTo = waypoints[i + 1]
            addSt(segFrom)
            val qs = "from=${Uri.encode(segFrom)}&to=${Uri.encode(segTo)}&ticket=ic&s=2&ws=3&al=0&shin=0&ex=0&hb=0&lb=0&sr=0"
            val html = httpGet("https://transit.yahoo.co.jp/search/result?$qs", 524288, 9000)
            if (html != null) {
                var segRoutes: List<RouteItem> = emptyList()
                val nextJson = extractTagInnerById(html, "__NEXT_DATA__")
                if (nextJson != null) {
                    try {
                        val pp = JSONObject(nextJson).optJSONObject("props")?.optJSONObject("pageProps")
                        if (pp != null) segRoutes = parseNextDataRoutes(pp, "ic")
                    } catch (_: Exception) {
                    }
                }
                if (segRoutes.isEmpty()) {
                    segRoutes = parseHtmlRoutes(html, "ic")
                }
                if (segRoutes.isNotEmpty()) {
                    val minTr = segRoutes.minOf { it.transfers }
                    // Include parallel local & rapid trains along the same commuter corridor
                    for (rt in segRoutes.filter { it.transfers <= minTr + 1 }.take(4)) {
                        for (lg in rt.legs) {
                            addSt(lg.from)
                            for (stRaw in lg.stopList) {
                                addSt(stripStopTimePrefix(stRaw))
                            }
                            addSt(lg.to)
                        }
                    }
                }
            }
            addSt(segTo)
        }

        val entry = CachedPassStations(System.currentTimeMillis(), ordered, normSet)
        if (ordered.size >= 2) {
            passStationCache[key] = entry
        }
        return entry
    }

    private fun lookupSubSegmentFare(
        fromSt: String,
        toSt: String,
        ticket: String,
        budget: IntArray,
        isCancelled: () -> Boolean
    ): Int {
        val nf = normStationKey(fromSt)
        val nt = normStationKey(toSt)
        if (nf.isEmpty() || nt.isEmpty() || nf == nt) return 0
        val key = "$nf|$nt|$ticket"
        val nowMs = System.currentTimeMillis()
        val cached = subFareCache[key]
        if (cached != null && (nowMs - cached.tsMs) in 0..SUBFARE_TTL_MS) {
            return cached.yen
        }
        if (budget[0] <= 0 || isCancelled()) return -1
        budget[0]--

        val qs = "from=${Uri.encode(nf)}&to=${Uri.encode(nt)}&ticket=$ticket&s=1&ws=3&al=0&shin=0&ex=0&hb=0&lb=1&sr=0"
        val html = httpGet("https://transit.yahoo.co.jp/search/result?$qs", 393216, 7000) ?: return -1
        var parsed: List<RouteItem> = emptyList()
        val nextJson = extractTagInnerById(html, "__NEXT_DATA__")
        if (nextJson != null) {
            try {
                val pp = JSONObject(nextJson).optJSONObject("props")?.optJSONObject("pageProps")
                if (pp != null) parsed = parseNextDataRoutes(pp, ticket)
            } catch (_: Exception) {
            }
        }
        if (parsed.isEmpty()) {
            parsed = parseHtmlRoutes(html, ticket)
        }
        val minYen = parsed.map { parseYenInt(it.baseFare.ifEmpty { it.fare }) }.filter { it > 0 }.minOrNull() ?: -1
        if (minYen > 0) {
            subFareCache[key] = CachedSubFare(System.currentTimeMillis(), minYen)
        }
        return minYen
    }

    private fun applyCommuterPassToRoute(
        route: RouteItem,
        passSet: Set<String>,
        ticket: String,
        budget: IntArray,
        isCancelled: () -> Boolean
    ): RouteItem {
        if (route.fareSections.isEmpty()) return route
        var anyChanged = false
        val newSections = ArrayList<FareSection>()

        for (fs in route.fareSections) {
            if (fs.yen <= 0) {
                newSections.add(fs)
                continue
            }
            val chain = ArrayList<String>()
            for (st in fs.stations) {
                val k = normStationKey(st)
                if (k.isNotEmpty() && (chain.isEmpty() || chain.last() != k)) {
                    chain.add(k)
                }
            }
            if (chain.size < 2) {
                val kf = normStationKey(fs.from)
                val kt = normStationKey(fs.to)
                if (kf.isNotEmpty() && kt.isNotEmpty() && kf != kt) {
                    chain.clear()
                    chain.add(kf)
                    chain.add(kt)
                }
            }
            if (chain.size < 2) {
                newSections.add(fs)
                continue
            }

            val stepCount = chain.size - 1
            val coveredSteps = BooleanArray(stepCount) { idx ->
                passSet.contains(chain[idx]) && passSet.contains(chain[idx + 1])
            }
            val allCovered = coveredSteps.all { it }
            val noneCovered = coveredSteps.none { it }

            if (allCovered) {
                anyChanged = true
                newSections.add(
                    fs.copy(
                        price = "0円",
                        yen = 0,
                        isTeiki = true,
                        origPrice = fs.price
                    )
                )
            } else if (noneCovered) {
                newSections.add(fs)
            } else {
                // Partial overlap (乗り越し精算): split into contiguous covered / uncovered spans
                data class Span(val from: String, val to: String, val covered: Boolean)
                val spans = ArrayList<Span>()
                var spanStart = 0
                while (spanStart < stepCount) {
                    val cov = coveredSteps[spanStart]
                    var spanEnd = spanStart
                    while (spanEnd + 1 < stepCount && coveredSteps[spanEnd + 1] == cov) {
                        spanEnd++
                    }
                    spans.add(Span(chain[spanStart], chain[spanEnd + 1], cov))
                    spanStart = spanEnd + 1
                }

                var partialOk = true
                var uncovSumYen = 0
                val tempSpans = ArrayList<FareSection>()
                for (sp in spans) {
                    if (sp.covered) {
                        tempSpans.add(
                            FareSection(
                                from = sp.from,
                                to = sp.to,
                                price = "0円",
                                yen = 0,
                                isTeiki = true
                            )
                        )
                    } else {
                        val subYen = lookupSubSegmentFare(sp.from, sp.to, ticket, budget, isCancelled)
                        if (subYen <= 0) {
                            partialOk = false
                            break
                        }
                        uncovSumYen += subYen
                        tempSpans.add(
                            FareSection(
                                from = sp.from,
                                to = sp.to,
                                price = formatYen(subYen),
                                yen = subYen,
                                isAdjust = true
                            )
                        )
                    }
                }

                if (partialOk && uncovSumYen < fs.yen) {
                    anyChanged = true
                    newSections.addAll(tempSpans)
                } else {
                    newSections.add(fs)
                }
            }
        }

        if (!anyChanged) return route

        val newBaseYen = newSections.sumOf { it.yen }
        val expYen = parseYenInt(route.expFare)
        val newTotalYen = newBaseYen + expYen
        return route.copy(
            origFare = route.fare,
            passApplied = true,
            fareYen = newTotalYen,
            fare = if (newTotalYen == 0) "0円" else formatYen(newTotalYen),
            baseFare = if (newBaseYen == 0) "0円" else formatYen(newBaseYen),
            fareSections = newSections
        )
    }

    private fun refreshCheapFlagAfterPass(routes: List<RouteItem>) {
        if (routes.isEmpty()) return
        for (r in routes) {
            r.flags.remove("安")
        }
        val minYen = routes.minOfOrNull { it.fareYen } ?: return
        val cheapest = routes.firstOrNull { it.fareYen == minYen }
        if (cheapest != null && !cheapest.flags.contains("安")) {
            cheapest.flags.add("安")
        }
    }

    // =========================================================================
    // Live Station Suggest (`/suggest`)
    // =========================================================================

    private fun executeSuggest(
        uri: Uri,
        wantZlib: Boolean,
        isCancelled: () -> Boolean
    ): HttpProxyEngine.ProxyResponse {
        val rawQ = (uri.getQueryParameter("q") ?: "").trim()
        if (rawQ.isEmpty()) {
            val emptyBytes = JSONObject().apply {
                put("ok", true)
                put("ver", ENGINE_VER)
                put("hira", "")
                put("cands", JSONArray())
                put("items", JSONArray())
            }.toString().toByteArray(Charsets.UTF_8)
            return wrapPayload(emptyBytes, wantZlib, "suggest(0)")
        }

        val cacheKey = rawQ.lowercase(Locale.US)
        val nowMs = System.currentTimeMillis()
        val cached = suggestCache[cacheKey]
        if (cached != null && (nowMs - cached.tsMs) in 0..SUGGEST_TTL_MS) {
            return wrapPayload(cached.bytes, wantZlib, "suggest(cached)")
        }

        val isAscii = Regex("^[A-Za-z][A-Za-z0-9 '\\-]*$").matches(rawQ)
        val compact = rawQ.lowercase(Locale.US).replace(Regex("[\\s\\-']+"), "")
        val hira = if (isAscii) romajiToHiragana(compact) else rawQ
        val aliasHit = if (isAscii) STATION_ROMAJI_ALIASES[compact] else null

        val cands = ArrayList<String>()
        val subMap = LinkedHashMap<String, String>()
        fun addStation(nameRaw: String, subInfo: String = "") {
            val clean = cleanInline(nameRaw).replace(Regex("(?:駅|えき|エキ)$"), "").trim()
            if (clean.isEmpty()) return
            if (!cands.contains(clean)) {
                cands.add(clean)
            }
            if (subInfo.isNotEmpty() && subMap[clean].isNullOrEmpty()) {
                subMap[clean] = subInfo
            }
        }

        if (aliasHit != null) {
            addStation(aliasHit, "主要駅")
        }

        val hasHira = Regex("[\\u3040-\\u309F]").containsMatchIn(hira)
        if (hasHira && !isCancelled()) {
            val gUrl = "https://www.google.com/transliterate?langpair=ja-Hira%7Cja&text=${Uri.encode("$hira,えき")}"
            val gBody = httpGet(gUrl, 16384, 4500)
            if (gBody != null) {
                try {
                    val outer = JSONArray(gBody)
                    if (outer.length() > 0) {
                        val firstSeg = outer.optJSONArray(0)
                        val listArr = firstSeg?.optJSONArray(1)
                        if (listArr != null) {
                            for (i in 0 until listArr.length().coerceAtMost(8)) {
                                val cand = listArr.optString(i, "")
                                if (cand.isNotEmpty()) addStation(cand)
                            }
                        }
                    }
                } catch (_: Exception) {
                }
            }
        }

        val seeds = ArrayList<String>()
        if (aliasHit != null) seeds.add(aliasHit)
        for (c in cands.take(2)) {
            if (!seeds.contains(c)) seeds.add(c)
        }
        if (seeds.isEmpty()) seeds.add(hira)

        for (seed in seeds.take(2)) {
            if (isCancelled()) break
            val hUrl = "https://express.heartrails.com/api/json?method=getStations&name=${Uri.encode(seed)}"
            val hBody = httpGet(hUrl, 32768, 4500)
            if (hBody != null) {
                try {
                    val stArr = JSONObject(hBody).optJSONObject("response")?.optJSONArray("station")
                    if (stArr != null) {
                        for (i in 0 until stArr.length().coerceAtMost(10)) {
                            val stObj = stArr.optJSONObject(i) ?: continue
                            val nm = optCleanString(stObj, "name")
                            val pref = optCleanString(stObj, "prefecture")
                            val ln = optCleanString(stObj, "line")
                            val sub = listOf(pref, ln).filter { it.isNotEmpty() }.joinToString("・")
                            if (nm.isNotEmpty()) addStation(nm, sub)
                        }
                    }
                } catch (_: Exception) {
                }
            }
        }

        if (cands.isEmpty() && hira.isNotEmpty()) {
            addStation(hira)
        }

        val itemsJson = JSONArray()
        val candsJson = JSONArray()
        for (nm in cands.take(10)) {
            candsJson.put(nm)
            itemsJson.put(JSONObject().apply {
                put("name", nm)
                val sub = subMap[nm] ?: ""
                if (sub.isNotEmpty()) put("sub", sub)
            })
        }

        val outBytes = JSONObject().apply {
            put("ok", true)
            put("ver", ENGINE_VER)
            put("q", rawQ)
            put("hira", hira)
            put("cands", candsJson)
            put("items", itemsJson)
        }.toString().toByteArray(Charsets.UTF_8)

        suggestCache[cacheKey] = CachedEntry(System.currentTimeMillis(), outBytes)
        return wrapPayload(outBytes, wantZlib, "suggest(${cands.size})")
    }

    // =========================================================================
    // Yahoo! Transit Route Parser (`__NEXT_DATA__` + HTML Fallback)
    // =========================================================================

    private fun buildYahooQuery(
        from: String,
        to: String,
        y: Int,
        m: Int,
        d: Int,
        hh: Int,
        mm: Int,
        type: String,
        sort: String,
        ticket: String,
        useExpress: Boolean,
        expKind: String = "1",
        walkSpeed: String = "3"
    ): String {
        val m1 = (mm.coerceIn(0, 59)) / 10
        val m2 = (mm.coerceIn(0, 59)) % 10
        val sb = StringBuilder()
        sb.append("from=").append(Uri.encode(from))
        sb.append("&to=").append(Uri.encode(to))
        sb.append("&y=").append(y)
        sb.append(String.format(Locale.US, "&m=%02d&d=%02d", m.coerceIn(1, 12), d.coerceIn(1, 31)))
        sb.append(String.format(Locale.US, "&hh=%02d&m1=%d&m2=%d", hh.coerceIn(0, 23), m1, m2))
        sb.append("&type=").append(type)
        sb.append("&ticket=").append(ticket)
        sb.append("&s=").append(sort)
        sb.append("&ws=").append(walkSpeed)
        sb.append("&expkind=").append(expKind)
        if (useExpress) {
            sb.append("&al=1&shin=1&ex=1&hb=1&lb=1&sr=1")
        } else {
            sb.append("&al=0&shin=0&ex=0&hb=0&lb=1&sr=0")
        }
        return sb.toString()
    }

    private fun parseYenInt(raw: String): Int {
        val digits = raw.replace(Regex("[^0-9]"), "")
        return digits.toIntOrNull() ?: 0
    }

    private fun formatYen(yen: Int): String {
        return if (yen > 0) String.format(Locale.US, "%,d円", yen) else ""
    }

    private fun extractEdgeStationName(edge: JSONObject): String {
        return cleanInline(
            optCleanString(edge, "stationName")
                .ifEmpty { optCleanString(edge, "pointName") }
                .ifEmpty { optCleanString(edge, "name") }
        )
    }

    private fun extractRpiTrack(cur: JSONObject, key: String, fallbackRaw: String): String {
        val rpi = cur.optJSONObject("ridingPositionInfo")
        if (rpi != null) {
            val arr = rpi.optJSONArray(key)
            if (arr != null && arr.length() > 0) {
                val sb = StringBuilder()
                for (i in 0 until arr.length()) {
                    sb.append(cleanInline(arr.optString(i, "")))
                }
                val joined = cleanTrack(sb.toString())
                if (joined.isNotEmpty()) return joined
            }
            val strVal = cleanTrack(optCleanString(rpi, key))
            if (strVal.isNotEmpty()) return strVal
        }
        return cleanTrack(fallbackRaw)
    }

    private fun extractRpiPosition(cur: JSONObject): String {
        val rpi = cur.optJSONObject("ridingPositionInfo")
        if (rpi != null) {
            val posArr = rpi.optJSONArray("position")
            if (posArr != null && posArr.length() > 0) {
                val parts = ArrayList<String>()
                for (i in 0 until posArr.length()) {
                    val item = cleanRidingPos(posArr.optString(i, ""))
                    if (item.isNotEmpty()) parts.add(item)
                }
                if (parts.isNotEmpty()) return parts.joinToString(" ")
            }
            val strPos = cleanRidingPos(optCleanString(rpi, "position"))
            if (strPos.isNotEmpty()) return strPos
        }
        return extractRidingPos(cur)
    }

    private fun parseNextDataRoutes(pageProps: JSONObject, ticketType: String = "ic"): List<RouteItem> {
        val features = findJsonArrayByKey(pageProps, "featureInfoList", 0) ?: return emptyList()
        val out = ArrayList<RouteItem>()

        for (idx in 0 until features.length().coerceAtMost(5)) {
            val f = features.optJSONObject(idx) ?: continue
            val summary = f.optJSONObject("summaryInfo") ?: JSONObject()
            val edges = f.optJSONArray("edgeInfoList") ?: continue
            if (edges.length() < 2) continue

            val legs = ArrayList<LegItem>()
            val fareMap = LinkedHashMap<String, FareGroupBuilder>()
            val expGroups = ArrayList<ExpGroupBuilder>()
            val edgeCount = edges.length()
            var summedExpYen = 0

            for (eIdx in 0 until edgeCount - 1) {
                val cur = edges.optJSONObject(eIdx) ?: continue
                val nxt = edges.optJSONObject(eIdx + 1) ?: continue

                val fromSt = extractEdgeStationName(cur)
                val toSt = extractEdgeStationName(nxt)
                val railRaw = cleanInline(
                    optCleanString(cur, "railName")
                        .ifEmpty { optCleanString(cur, "railNameExcludingDestination") }
                        .ifEmpty { optCleanString(cur, "accessName") }
                )
                if (fromSt.isEmpty() && toSt.isEmpty()) continue
                val dest = cleanInline(optCleanString(cur, "destination"))
                val lineLbl = if (dest.isNotEmpty() && !railRaw.contains(dest)) {
                    val destClean = if (dest.endsWith("行") || dest.endsWith("方面")) dest else "${dest}行"
                    "$railRaw・$destClean"
                } else {
                    railRaw.ifEmpty { "移動" }
                }

                val depTime = extractEdgeTime(cur, preferLast = true)
                val arrTime = extractEdgeTime(nxt, preferLast = false)

                val depTrk = extractRpiTrack(
                    cur,
                    "departure",
                    optCleanString(cur, "departureTrackNumber")
                        .ifEmpty { optCleanString(cur, "trackNumber") }
                        .ifEmpty { optCleanString(cur, "platform") }
                )
                val arrTrk = extractRpiTrack(
                    cur,
                    "arrival",
                    optCleanString(cur, "arrivalTrackNumber")
                        .ifEmpty { optCleanString(nxt, "arrivalTrackNumber") }
                )
                val pos = extractRpiPosition(cur)
                val stopList = extractStopList(cur, fromSt, toSt)
                val stopCnt = cur.optInt("stopStationCount", 0).let {
                    if (it > 0) "${it}駅" else if (stopList.isNotEmpty()) "${stopList.size + 1}駅" else ""
                }
                val warn = cleanInline(
                    optCleanString(cur, "railStatus")
                        .ifEmpty { optCleanString(cur, "preCautionalComment") }
                        .ifEmpty { optCleanString(cur, "warning") }
                )
                val isFirstSt = cur.optBoolean("firstStation", false)
                val isWalk = lineLbl.contains("徒歩")

                // Group through-fares into a single FareSection; split only when edgeGroup changes!
                val pInfo = cur.optJSONObject("priceInfo")
                if (pInfo != null) {
                    val legCashOnly = pInfo.optBoolean("cashOnly", false)
                    val priceYen = parseYenInt(optCleanString(pInfo, "price"))
                    val grpKey = optCleanString(pInfo, "edgeGroup").ifEmpty { "${eIdx}_$eIdx" }
                    if (priceYen > 0) {
                        val existing = fareMap[grpKey]
                        if (existing == null) {
                            val stChain = ArrayList<String>()
                            if (fromSt.isNotEmpty()) stChain.add(fromSt)
                            for (stRaw in stopList) stChain.add(stripStopTimePrefix(stRaw))
                            if (toSt.isNotEmpty()) stChain.add(toSt)
                            fareMap[grpKey] = FareGroupBuilder(
                                key = grpKey,
                                from = fromSt,
                                to = toSt,
                                yen = priceYen,
                                cashOnly = legCashOnly,
                                trainLegCount = if (isWalk) 0 else 1,
                                stations = stChain
                            )
                        } else {
                            if (toSt.isNotEmpty()) existing.to = toSt
                            if (priceYen > existing.yen) existing.yen = priceYen
                            if (legCashOnly) existing.cashOnly = true
                            if (!isWalk) existing.trainLegCount += 1
                            for (stRaw in stopList) existing.stations.add(stripStopTimePrefix(stRaw))
                            if (toSt.isNotEmpty()) existing.stations.add(toSt)
                        }
                    }

                    val expYen = parseYenInt(optCleanString(pInfo, "expPrice"))
                    val rawExpType = cleanInline(optCleanString(pInfo, "expType")).ifEmpty { "特急料金" }
                    val isExpDisp = if (pInfo.has("isExpDisplay")) pInfo.optBoolean("isExpDisplay", false) else (expYen > 0)
                    val isExpFirst = if (pInfo.has("isExpFirst")) pInfo.optBoolean("isExpFirst", true) else true
                    if (expYen > 0) {
                        if (isExpDisp && isExpFirst) {
                            expGroups.add(ExpGroupBuilder(from = fromSt, to = toSt, type = rawExpType, yen = expYen))
                            summedExpYen += expYen
                        } else if (expGroups.isNotEmpty()) {
                            expGroups.last().to = toSt
                        }
                    }
                }

                legs.add(
                    LegItem(
                        from = fromSt,
                        to = toSt,
                        dep = depTime,
                        arr = arrTime,
                        line = lineLbl,
                        depTrack = depTrk,
                        arrTrack = arrTrk,
                        pos = pos,
                        stops = stopCnt,
                        stopList = stopList,
                        warn = warn,
                        firstStation = isFirstSt
                    )
                )
            }
            if (legs.isEmpty()) continue

            val dep = normalizeHm(optCleanString(summary, "departureTime")).ifEmpty { legs.first().dep }
            val arr = normalizeHm(optCleanString(summary, "arrivalTime")).ifEmpty { legs.last().arr }
            val rawTotalTime = cleanInline(optCleanString(summary, "totalTime"))
            val durMin = parseMinutes(rawTotalTime).let { if (it > 0) it else diffHmMinutes(dep, arr) }
            val durStr = when {
                rawTotalTime.contains("分") || rawTotalTime.contains("時間") -> rawTotalTime
                durMin > 0 -> "${durMin}分"
                else -> ""
            }
            val timeOnBoard = cleanInline(optCleanString(summary, "timeOnBoard"))
            val distance = cleanInline(optCleanString(summary, "distance"))

            val priceInfoObj = summary.optJSONObject("priceInfo")
            val rawPrice = cleanInline(
                optCleanString(summary, "totalPrice")
                    .ifEmpty { if (priceInfoObj != null) optCleanString(priceInfoObj, "totalPrice") else "" }
            )
            val fareYen = parseYenInt(rawPrice)
            val fareStr = when {
                fareYen > 0 -> formatYen(fareYen)
                rawPrice.isNotEmpty() -> rawPrice
                else -> "-"
            }

            val priceDetail = cleanInline(optCleanString(summary, "totalPriceDetail"))
            val detailBaseYen = Regex("乗車券\\s*([0-9,]+)円").find(priceDetail)
                ?.groupValues?.get(1)?.let { parseYenInt(it) } ?: 0
            val detailExpYen = Regex("(?:特別料金|特急料金)\\s*([0-9,]+)円").find(priceDetail)
                ?.groupValues?.get(1)?.let { parseYenInt(it) } ?: 0

            val finalExpYen = if (detailExpYen > 0) detailExpYen else summedExpYen
            val finalBaseYen = when {
                detailBaseYen > 0 -> detailBaseYen
                finalExpYen > 0 && fareYen > finalExpYen -> fareYen - finalExpYen
                fareYen > 0 -> fareYen
                else -> 0
            }
            val baseFareStr = formatYen(finalBaseYen)
            val expFareStr = formatYen(finalExpYen)

            val fareSections = ArrayList<FareSection>()
            for (gb in fareMap.values) {
                fareSections.add(
                    FareSection(
                        from = gb.from,
                        to = gb.to,
                        price = formatYen(gb.yen),
                        yen = gb.yen,
                        isThrough = gb.trainLegCount >= 2,
                        cashOnly = gb.cashOnly,
                        stations = gb.stations
                    )
                )
            }
            if (fareSections.isEmpty() && finalBaseYen > 0) {
                val allSt = ArrayList<String>()
                for (lg in legs) {
                    if (lg.from.isNotEmpty()) allSt.add(lg.from)
                    for (sr in lg.stopList) allSt.add(stripStopTimePrefix(sr))
                    if (lg.to.isNotEmpty()) allSt.add(lg.to)
                }
                fareSections.add(
                    FareSection(
                        from = legs.first().from,
                        to = legs.last().to,
                        price = baseFareStr,
                        yen = finalBaseYen,
                        isThrough = legs.count { !it.line.contains("徒歩") } >= 2,
                        stations = allSt
                    )
                )
            }

            val expSections = expGroups.map {
                ExpSection(from = it.from, to = it.to, type = it.type, price = formatYen(it.yen), yen = it.yen)
            }

            val transfers = optCleanString(summary, "transferCount").replace(Regex("[^0-9]"), "").toIntOrNull()
                ?: (legs.count { !it.line.contains("徒歩") } - 1).coerceAtLeast(0)

            val flags = ArrayList<String>()
            val statusObj = summary.optJSONObject("statusInfo") ?: f.optJSONObject("statusInfo")
            if (summary.optBoolean("isFast") || summary.optBoolean("fast") || statusObj?.optBoolean("isFast") == true || statusObj?.optString("fast") == "1") flags.add("早")
            if (summary.optBoolean("isEasy") || summary.optBoolean("easy") || statusObj?.optBoolean("isEasy") == true || statusObj?.optString("easy") == "1") flags.add("楽")
            if (summary.optBoolean("isCheap") || summary.optBoolean("cheap") || statusObj?.optBoolean("isCheap") == true || statusObj?.optString("cheap") == "1") flags.add("安")

            out.add(
                RouteItem(
                    no = out.size + 1,
                    dep = dep,
                    arr = arr,
                    dur = durStr,
                    durMin = durMin,
                    timeOnBoard = timeOnBoard,
                    distance = distance,
                    fare = fareStr,
                    fareYen = fareYen,
                    baseFare = baseFareStr,
                    expFare = expFareStr,
                    ticketType = ticketType,
                    transfers = transfers,
                    flags = flags,
                    fareSections = fareSections,
                    expSections = expSections,
                    legs = legs
                )
            )
        }
        return out
    }

    private fun extractStopList(cur: JSONObject, fromSt: String, toSt: String): List<String> {
        val arr = cur.optJSONArray("stopStationList")
            ?: cur.optJSONArray("stationList")
            ?: cur.optJSONArray("passStationList")
            ?: return emptyList()
        val normFrom = fromSt.replace(Regex("駅$"), "").trim()
        val normTo = toSt.replace(Regex("駅$"), "").trim()
        val out = ArrayList<String>()
        val jstFmt = SimpleDateFormat("HH:mm", Locale.US).apply {
            timeZone = TimeZone.getTimeZone("Asia/Tokyo")
        }

        for (i in 0 until arr.length()) {
            val item = arr.opt(i) ?: continue
            var stName = ""
            var stTime = ""
            when (item) {
                is JSONObject -> {
                    stName = cleanInline(
                        optCleanString(item, "stationName")
                            .ifEmpty { optCleanString(item, "pointName") }
                            .ifEmpty { optCleanString(item, "name") }
                            .ifEmpty { optCleanString(item, "stopName") }
                    )
                    stTime = normalizeHm(optCleanString(item, "departureTime"))
                        .ifEmpty { normalizeHm(optCleanString(item, "arrivalTime")) }
                        .ifEmpty { normalizeHm(optCleanString(item, "time")) }
                    if (stTime.isEmpty()) {
                        val unixTs = item.optLong("unixTimestamp", 0L)
                        if (unixTs > 1_000_000_000L) {
                            val ms = if (unixTs < 100_000_000_000L) unixTs * 1000L else unixTs
                            stTime = jstFmt.format(java.util.Date(ms))
                        }
                    }
                }
                is String -> {
                    stName = cleanInline(item)
                }
            }
            val cmp = stName.replace(Regex("駅$"), "").trim()
            if (cmp.isEmpty() || cmp == normFrom || cmp == normTo) continue
            out.add(if (stTime.isNotEmpty()) "$stTime $stName" else stName)
        }
        return out
    }

    private fun extractEdgeTime(edge: JSONObject, preferLast: Boolean): String {
        val directKey = if (preferLast) "departureTime" else "arrivalTime"
        val direct = normalizeHm(edge.optString(directKey, ""))
        if (direct.isNotEmpty()) return direct

        val tArr = edge.optJSONArray("timeInfo")
        if (tArr != null && tArr.length() > 0) {
            val pickIdx = if (preferLast) tArr.length() - 1 else 0
            val item = tArr.optJSONObject(pickIdx)
            if (item != null) {
                val t = normalizeHm(item.optString("time", ""))
                if (t.isNotEmpty()) return t
            }
            val rawS = normalizeHm(tArr.optString(pickIdx, ""))
            if (rawS.isNotEmpty()) return rawS
        }
        return normalizeHm(edge.optString("time", ""))
    }

    private fun parseHtmlRoutes(html: String, ticketType: String = "ic"): List<RouteItem> {
        val out = ArrayList<RouteItem>()
        for (rNo in 1..5) {
            val idMarker = "id=\"route0$rNo\""
            val startIdx = html.indexOf(idMarker)
            if (startIdx < 0) continue
            val nextMarker = "id=\"route0${rNo + 1}\""
            val nextIdx = html.indexOf(nextMarker, startIdx + idMarker.length)
            val endIdx = if (nextIdx > startIdx) nextIdx else (startIdx + 65000).coerceAtMost(html.length)
            val block = html.substring(startIdx, endIdx)

            val summaryTxt = cleanInline(stripHtml(extractDivClassBlock(block, "routeSummary") ?: block.take(3000)))
            val tmMatch = Regex("(\\d{1,2}:\\d{2})発[^0-9]*(\\d{1,2}:\\d{2})着").find(summaryTxt)
            val durMatch = Regex("(\\d+時間\\s*\\d+分|\\d+分)").find(summaryTxt)
            val boardMatch = Regex("乗車\\s*(\\d+時間\\s*\\d+分|\\d+分)").find(summaryTxt)
            val distMatch = Regex("([0-9.]+km)").find(summaryTxt)
            val fareMatch = Regex("([0-9,]+)円").find(summaryTxt)
            val baseMatch = Regex("乗車券\\s*([0-9,]+)円").find(summaryTxt)
            val expMatch = Regex("(?:特別料金|特急料金)\\s*([0-9,]+)円").find(summaryTxt)
            val trMatch = Regex("乗換[：:\\s]*(\\d+)回").find(summaryTxt)

            val flags = ArrayList<String>()
            if (block.contains("icnPriTime") || block.contains("icnPriFast") || summaryTxt.contains("[早]")) flags.add("早")
            if (block.contains("icnPriEasy") || summaryTxt.contains("[楽]")) flags.add("楽")
            if (block.contains("icnPriCheap") || summaryTxt.contains("[安]")) flags.add("安")

            val detailHtml = extractDivClassBlock(block, "routeDetail") ?: block
            val stationBlocks = extractAllClassBlocks(detailHtml, "div", "station")
            val transportBlocks = extractAllClassBlocks(detailHtml, "li", "transport")
            var searchBetweenFrom = 0

            val legs = ArrayList<LegItem>()
            val fareSections = ArrayList<FareSection>()
            val expSections = ArrayList<ExpSection>()
            var pendingFrom = ""
            var pendingTrainLegs = 0
            val pendingStations = ArrayList<String>()

            if (stationBlocks.size >= 2) {
                for (i in 0 until stationBlocks.size - 1) {
                    val stA = stationBlocks[i]
                    val stB = stationBlocks[i + 1]
                    val trHtml = if (i < transportBlocks.size) transportBlocks[i] else ""

                    val posA = detailHtml.indexOf(stA, searchBetweenFrom).let { if (it >= 0) it else searchBetweenFrom }
                    val posB = detailHtml.indexOf(stB, posA + stA.length).let { if (it > posA) it else detailHtml.length }
                    searchBetweenFrom = posB
                    val betweenHtml = detailHtml.substring((posA + stA.length).coerceAtMost(posB), posB)

                    val nameA = extractStationNameFromHtml(stA)
                    val nameB = extractStationNameFromHtml(stB)
                    val htmlStopList = extractHtmlStopList(betweenHtml, nameA, nameB)
                    val timesA = Regex("(\\d{1,2}:\\d{2})").findAll(stripHtml(stA)).map { normalizeHm(it.groupValues[1]) }.toList()
                    val timesB = Regex("(\\d{1,2}:\\d{2})").findAll(stripHtml(stB)).map { normalizeHm(it.groupValues[1]) }.toList()

                    val depT = timesA.lastOrNull() ?: ""
                    val arrT = timesB.firstOrNull() ?: ""
                    val isFirstTrain = trHtml.contains("当駅始発")
                    val trTxt = cleanInline(stripHtml(trHtml))
                        .replace("当駅始発", "")
                        .replace(Regex("^\\[[^\\]]+\\]\\s*"), "")
                    val stopM = Regex("(\\d+駅)").find(cleanInline(stripHtml(betweenHtml)))
                    val stops = stopM?.groupValues?.get(1)
                        ?: (if (htmlStopList.isNotEmpty()) "${htmlStopList.size + 1}駅" else "")
                    val lineClean = trTxt.replace(Regex("\\d+駅.*$"), "").trim().ifEmpty { "移動" }

                    val platTxt = cleanInline(stripHtml(extractAllClassBlocks(betweenHtml, "li", "platform").firstOrNull() ?: ""))
                    val platDepM = Regex("\\[発\\]\\s*([^→\\[]+)").find(platTxt)
                    val platArrM = Regex("\\[着\\]\\s*(.+)$").find(platTxt)
                    val depTrackM = Regex("([0-9０-９A-Za-z]+番(?:線|ホーム))").find(stripHtml(stA))
                    val arrTrackM = Regex("([0-9０-９A-Za-z]+番(?:線|ホーム))").find(stripHtml(stB))
                    val depTrk = cleanTrack(platDepM?.groupValues?.get(1) ?: depTrackM?.groupValues?.get(1) ?: "")
                    val arrTrk = cleanTrack(platArrM?.groupValues?.get(1) ?: arrTrackM?.groupValues?.get(1) ?: "")

                    val rideTxt = cleanInline(stripHtml(extractAllClassBlocks(betweenHtml, "li", "ridingPos").firstOrNull() ?: ""))
                    val posVal = cleanRidingPos(rideTxt).ifEmpty {
                        Regex("乗車位置[：:\\s]*([^\\s\\]]+)").find(stripHtml(stA) + " " + trTxt)?.groupValues?.get(1) ?: ""
                    }

                    if (pendingFrom.isEmpty() && nameA.isNotEmpty()) pendingFrom = nameA
                    if (!lineClean.contains("徒歩")) pendingTrainLegs++
                    if (nameA.isNotEmpty()) pendingStations.add(nameA)
                    for (sr in htmlStopList) pendingStations.add(stripStopTimePrefix(sr))
                    if (nameB.isNotEmpty()) pendingStations.add(nameB)

                    val fareParagraphs = Regex("<p[^>]*class=[\"'][^\"']*\\bfare\\b[^\"']*[\"'][^>]*>([\\s\\S]*?)</p>", RegexOption.IGNORE_CASE)
                        .findAll(betweenHtml)
                    for (fp in fareParagraphs) {
                        val fTxt = cleanInline(stripHtml(fp.groupValues[1]))
                        val expItemM = Regex("(自由席|指定席|グリーン|特急[^：:0-9]*)[：:\\s]*([0-9,]+)円").find(fTxt)
                        if (expItemM != null) {
                            val ey = parseYenInt(expItemM.groupValues[2])
                            if (ey > 0) {
                                expSections.add(
                                    ExpSection(
                                        from = nameA,
                                        to = nameB,
                                        type = expItemM.groupValues[1].trim(),
                                        price = formatYen(ey),
                                        yen = ey
                                    )
                                )
                            }
                        } else {
                            val baseItemM = Regex("([0-9,]+)円").find(fTxt)
                            if (baseItemM != null) {
                                val by = parseYenInt(baseItemM.groupValues[1])
                                if (by > 0) {
                                    fareSections.add(
                                        FareSection(
                                            from = pendingFrom.ifEmpty { nameA },
                                            to = nameB,
                                            price = formatYen(by),
                                            yen = by,
                                            isThrough = pendingTrainLegs >= 2,
                                            stations = ArrayList(pendingStations)
                                        )
                                    )
                                    pendingFrom = ""
                                    pendingTrainLegs = 0
                                    pendingStations.clear()
                                }
                            }
                        }
                    }

                    if (nameA.isNotEmpty() || nameB.isNotEmpty()) {
                        legs.add(
                            LegItem(
                                from = nameA,
                                to = nameB,
                                dep = depT,
                                arr = arrT,
                                line = lineClean.take(36),
                                depTrack = depTrk,
                                arrTrack = arrTrk,
                                pos = posVal,
                                stops = stops,
                                stopList = htmlStopList,
                                firstStation = isFirstTrain
                            )
                        )
                    }
                }
            }
            if (legs.isEmpty()) continue

            val dep = tmMatch?.groupValues?.get(1)?.let { normalizeHm(it) } ?: legs.first().dep
            val arr = tmMatch?.groupValues?.get(2)?.let { normalizeHm(it) } ?: legs.last().arr
            val durStr = durMatch?.groupValues?.get(1)?.replace(" ", "") ?: ""
            val durMin = parseMinutes(durStr).let { if (it > 0) it else diffHmMinutes(dep, arr) }
            val fareYen = fareMatch?.groupValues?.get(1)?.replace(",", "")?.toIntOrNull() ?: 0
            val fareStr = if (fareYen > 0) formatYen(fareYen) else "-"
            val baseStr = baseMatch?.groupValues?.get(1)?.let { "${it}円" } ?: (if (fareYen > 0) fareStr else "")
            val expStr = expMatch?.groupValues?.get(1)?.let { "${it}円" } ?: ""
            val transfers = trMatch?.groupValues?.get(1)?.toIntOrNull()
                ?: if (summaryTxt.contains("乗換：なし") || summaryTxt.contains("乗換:なし")) 0
                else (legs.count { !it.line.contains("徒歩") } - 1).coerceAtLeast(0)

            if (fareSections.isEmpty() && parseYenInt(baseStr) > 0) {
                fareSections.add(
                    FareSection(
                        from = legs.first().from,
                        to = legs.last().to,
                        price = baseStr,
                        yen = parseYenInt(baseStr),
                        isThrough = legs.count { !it.line.contains("徒歩") } >= 2
                    )
                )
            }

            out.add(
                RouteItem(
                    no = out.size + 1,
                    dep = dep,
                    arr = arr,
                    dur = if (durStr.isNotEmpty()) durStr else if (durMin > 0) "${durMin}分" else "",
                    durMin = durMin,
                    timeOnBoard = boardMatch?.groupValues?.get(1)?.replace(" ", "") ?: "",
                    distance = distMatch?.groupValues?.get(1) ?: "",
                    fare = fareStr,
                    fareYen = fareYen,
                    baseFare = baseStr,
                    expFare = expStr,
                    ticketType = ticketType,
                    transfers = transfers,
                    flags = flags,
                    fareSections = fareSections,
                    expSections = expSections,
                    legs = legs
                )
            )
        }
        return out
    }

    private fun enrichAutoFlags(routes: List<RouteItem>) {
        if (routes.isEmpty()) return
        val anyFlags = routes.any { it.flags.isNotEmpty() }
        if (anyFlags) return

        val validDur = routes.filter { it.durMin > 0 }
        val minDur = validDur.minOfOrNull { it.durMin }
        val validFare = routes.filter { it.fareYen > 0 }
        val minFare = validFare.minOfOrNull { it.fareYen }
        val minTr = routes.minOfOrNull { it.transfers }

        var markedFast = false
        var markedCheap = false
        var markedEasy = false
        for (r in routes) {
            if (!markedFast && minDur != null && r.durMin == minDur) {
                r.flags.add("早")
                markedFast = true
            }
            if (!markedEasy && minTr != null && r.transfers == minTr) {
                r.flags.add("楽")
                markedEasy = true
            }
            if (!markedCheap && minFare != null && r.fareYen == minFare) {
                r.flags.add("安")
                markedCheap = true
            }
        }
    }

    private fun collectStationCandidates(
        node: Any?,
        fromOut: MutableList<String>,
        toOut: MutableList<String>,
        depth: Int = 0
    ) {
        if (node == null || depth > 5) return
        if (node is JSONObject) {
            val keys = node.keys()
            while (keys.hasNext()) {
                val k = keys.next()
                val kl = k.lowercase(Locale.US)
                val v = node.opt(k)
                if (v is JSONArray && (kl.contains("candidate") || kl.contains("suggest"))) {
                    val target = if (kl.contains("to")) toOut else fromOut
                    for (i in 0 until v.length()) {
                        val item = v.opt(i)
                        val name = when (item) {
                            is JSONObject -> cleanInline(item.optString("name", "").ifEmpty { item.optString("stationName", "") })
                            is String -> cleanInline(item)
                            else -> ""
                        }
                        if (name.isNotEmpty()) target.add(name)
                    }
                } else {
                    collectStationCandidates(v, fromOut, toOut, depth + 1)
                }
            }
        }
    }

    private fun parseHtmlCandidates(html: String, fromOut: MutableList<String>, toOut: MutableList<String>) {
        val selRegex = Regex("<select[^>]*name=[\"'](from|to)[\"'][^>]*>([\\s\\S]*?)</select>", RegexOption.IGNORE_CASE)
        for (m in selRegex.findAll(html)) {
            val which = m.groupValues[1].lowercase(Locale.US)
            val optsHtml = m.groupValues[2]
            val target = if (which == "to") toOut else fromOut
            val optRegex = Regex("<option[^>]*>([^<]+)</option>", RegexOption.IGNORE_CASE)
            for (om in optRegex.findAll(optsHtml)) {
                val nm = cleanInline(decodeEntities(om.groupValues[1]))
                if (nm.isNotEmpty()) target.add(nm)
            }
        }
    }

    private fun findJsonArrayByKey(obj: JSONObject, targetKey: String, depth: Int): JSONArray? {
        if (obj.has(targetKey)) {
            val direct = obj.optJSONArray(targetKey)
            if (direct != null && direct.length() > 0) return direct
        }
        if (depth >= 4) return null
        val keys = obj.keys()
        while (keys.hasNext()) {
            val k = keys.next()
            val child = obj.optJSONObject(k)
            if (child != null) {
                val hit = findJsonArrayByKey(child, targetKey, depth + 1)
                if (hit != null) return hit
            }
        }
        return null
    }

    private fun extractTagInnerById(html: String, id: String): String? {
        val idx = html.indexOf("id=\"$id\"")
        if (idx < 0) return null
        val gt = html.indexOf('>', idx)
        if (gt < 0) return null
        val end = html.indexOf("</script>", gt + 1)
        if (end < 0) return null
        return html.substring(gt + 1, end).trim()
    }

    private fun extractStationNameFromHtml(stBlock: String): String {
        val dt = Regex("<dt[^>]*>([\\s\\S]*?)</dt>", RegexOption.IGNORE_CASE).find(stBlock)
        if (dt != null) {
            val raw = cleanInline(stripHtml(dt.groupValues[1]))
                .replace(Regex("(時刻表|構内図|路線図|地図|出口|周辺).*$"), "")
                .trim()
            if (raw.isNotEmpty()) return raw
        }
        val a = Regex("<a[^>]*>([^<]+)</a>").find(stBlock)
        return if (a != null) cleanInline(decodeEntities(a.groupValues[1])) else ""
    }

    private fun extractHtmlStopList(betweenHtml: String, fromName: String, toName: String): List<String> {
        val stopBlock = extractDivClassBlock(betweenHtml, "stop")
            ?: extractAllClassBlocks(betweenHtml, "ul", "stop").firstOrNull()
            ?: return emptyList()
        val normFrom = fromName.replace(Regex("駅$"), "").trim()
        val normTo = toName.replace(Regex("駅$"), "").trim()
        val out = ArrayList<String>()
        val liRe = Regex("<li[^>]*>([\\s\\S]*?)</li>", RegexOption.IGNORE_CASE)
        for (m in liRe.findAll(stopBlock)) {
            val rawTxt = cleanInline(stripHtml(m.groupValues[1]))
            if (rawTxt.isEmpty()) continue
            val tmM = Regex("(\\d{1,2}:\\d{2})").find(rawTxt)
            val tm = if (tmM != null) normalizeHm(tmM.groupValues[1]) else ""
            val nameOnly = rawTxt
                .replace(Regex("\\d{1,2}:\\d{2}[着発/・\\s]*"), " ")
                .replace(Regex("(時刻表|構内図|路線図|地図|出口|周辺).*$"), "")
                .replace(Regex("^[着発/・\\s]+|[着発/・\\s]+$"), "")
                .trim()
            val cmp = nameOnly.replace(Regex("駅$"), "").trim()
            if (cmp.isEmpty() || cmp == normFrom || cmp == normTo) continue
            out.add(if (tm.isNotEmpty()) "$tm $nameOnly" else nameOnly)
        }
        return out
    }

    private fun extractDivClassBlock(html: String, className: String): String? {
        return extractAllClassBlocks(html, "div", className).firstOrNull()
            ?: extractAllClassBlocks(html, "dl", className).firstOrNull()
    }

    private fun extractAllClassBlocks(html: String, tag: String, className: String): List<String> {
        val out = ArrayList<String>()
        val openRe = Regex("<$tag\\b[^>]*class=[\"'][^\"']*\\b$className\\b[^\"']*[\"'][^>]*>", RegexOption.IGNORE_CASE)
        val tagTokenRe = Regex("</?$tag\\b", RegexOption.IGNORE_CASE)
        var searchPos = 0
        while (searchPos < html.length) {
            val m = openRe.find(html, searchPos) ?: break
            val start = m.range.first
            var depth = 1
            var cursor = m.range.last + 1
            var endPos = html.length
            while (cursor < html.length && depth > 0) {
                val tm = tagTokenRe.find(html, cursor) ?: break
                if (tm.value.startsWith("</")) {
                    depth--
                    if (depth == 0) {
                        val closeGt = html.indexOf('>', tm.range.last)
                        endPos = if (closeGt >= 0) closeGt + 1 else tm.range.last + 1
                        break
                    }
                } else {
                    depth++
                }
                cursor = tm.range.last + 1
            }
            out.add(html.substring(start, endPos))
            searchPos = endPos
        }
        return out
    }

    internal fun normalizeStationQuery(raw: String): String {
        val trimmed = raw.trim()
        if (!Regex("^[A-Za-z][A-Za-z0-9 '\\-]*$").matches(trimmed)) {
            return trimmed
        }
        val compact = trimmed.lowercase(Locale.US).replace(Regex("[\\s\\-']+"), "")
        STATION_ROMAJI_ALIASES[compact]?.let { return it }
        return romajiToHiragana(compact)
    }

    private val ROMAJI_TABLE: List<Pair<String, String>> = listOf(
        "kya" to "きゃ", "kyu" to "きゅ", "kyo" to "きょ",
        "sha" to "しゃ", "shu" to "しゅ", "sho" to "しょ", "sya" to "しゃ", "syu" to "しゅ", "syo" to "しょ",
        "cha" to "ちゃ", "chu" to "ちゅ", "cho" to "ちょ", "tya" to "ちゃ", "tyu" to "ちゅ", "tyo" to "ちょ",
        "nya" to "にゃ", "nyu" to "にゅ", "nyo" to "にょ",
        "hya" to "ひゃ", "hyu" to "ひゅ", "hyo" to "ひょ",
        "mya" to "みゃ", "myu" to "みゅ", "myo" to "みょ",
        "rya" to "りゃ", "ryu" to "りゅ", "ryo" to "りょ",
        "gya" to "ぎゃ", "gyu" to "ぎゅ", "gyo" to "ぎょ",
        "ja" to "じゃ", "ju" to "じゅ", "jo" to "じょ", "jya" to "じゃ", "jyu" to "じゅ", "jyo" to "じょ",
        "bya" to "びゃ", "byu" to "びゅ", "byo" to "びょ",
        "pya" to "ぴゃ", "pyu" to "ぴゅ", "pyo" to "ぴょ",
        "shi" to "し", "chi" to "ち", "tsu" to "つ",
        "ka" to "か", "ki" to "き", "ku" to "く", "ke" to "け", "ko" to "こ",
        "sa" to "さ", "si" to "し", "su" to "す", "se" to "せ", "so" to "そ",
        "ta" to "た", "ti" to "ち", "tu" to "つ", "te" to "て", "to" to "と",
        "na" to "な", "ni" to "に", "nu" to "ぬ", "ne" to "ね", "no" to "の",
        "ha" to "は", "hi" to "ひ", "fu" to "ふ", "hu" to "ふ", "he" to "へ", "ho" to "ほ",
        "ma" to "ま", "mi" to "み", "mu" to "む", "me" to "め", "mo" to "も",
        "ya" to "や", "yu" to "ゆ", "yo" to "よ",
        "ra" to "ら", "ri" to "り", "ru" to "る", "re" to "れ", "ro" to "ろ",
        "wa" to "わ", "wo" to "を", "nn" to "ん",
        "ga" to "が", "gi" to "ぎ", "gu" to "ぐ", "ge" to "げ", "go" to "ご",
        "za" to "ざ", "ji" to "じ", "zi" to "じ", "zu" to "ず", "ze" to "ぜ", "zo" to "ぞ",
        "da" to "だ", "di" to "ぢ", "du" to "づ", "de" to "で", "do" to "ど",
        "ba" to "ば", "bi" to "び", "bu" to "ぶ", "be" to "べ", "bo" to "ぼ",
        "pa" to "ぱ", "pi" to "ぴ", "pu" to "ぷ", "pe" to "ぺ", "po" to "ぽ",
        "a" to "あ", "i" to "い", "u" to "う", "e" to "え", "o" to "お"
    )

    private fun romajiToHiragana(s: String): String {
        val sb = StringBuilder()
        var i = 0
        val n = s.length
        while (i < n) {
            if (i + 1 < n && s[i] == s[i + 1] && s[i] in 'a'..'z' && s[i] !in "aiueon") {
                sb.append('っ')
                i++
                continue
            }
            if (s[i] == 'm' && i + 1 < n && (s[i + 1] == 'b' || s[i + 1] == 'p')) {
                sb.append('ん')
                i++
                continue
            }
            var matched = false
            for ((rom, kana) in ROMAJI_TABLE) {
                if (s.startsWith(rom, i)) {
                    sb.append(kana)
                    i += rom.length
                    matched = true
                    break
                }
            }
            if (matched) continue
            if (s[i] == 'n') {
                sb.append('ん')
                i++
            } else {
                sb.append(s[i])
                i++
            }
        }
        return sb.toString()
    }

    private fun normalizeHm(raw: String): String {
        val m = Regex("(\\d{1,2}):(\\d{2})").find(raw)
        if (m != null) {
            val hh = m.groupValues[1].toIntOrNull() ?: return ""
            val mm = m.groupValues[2].toIntOrNull() ?: return ""
            return String.format(Locale.US, "%02d:%02d", hh, mm)
        }
        val m4 = Regex("^(\\d{2})(\\d{2})$").find(raw.trim())
        if (m4 != null) {
            val hh = m4.groupValues[1].toIntOrNull() ?: return ""
            val mm = m4.groupValues[2].toIntOrNull() ?: return ""
            if (hh in 0..29 && mm in 0..59) {
                return String.format(Locale.US, "%02d:%02d", hh, mm)
            }
        }
        return ""
    }

    private fun optCleanString(obj: JSONObject, key: String): String {
        val v = obj.opt(key) ?: return ""
        if (v === JSONObject.NULL) return ""
        return when (v) {
            is String -> if (v == "null") "" else v
            is Number -> v.toString()
            else -> ""
        }
    }

    private fun extractRidingPos(cur: JSONObject): String {
        val direct = optCleanString(cur, "ridingPosition")
        if (direct.isNotEmpty()) return cleanRidingPos(direct)
        val rpObj = cur.optJSONObject("ridingPosition")
        if (rpObj != null) {
            val sub = optCleanString(rpObj, "name")
                .ifEmpty { optCleanString(rpObj, "description") }
                .ifEmpty { optCleanString(rpObj, "text") }
            if (sub.isNotEmpty()) return cleanRidingPos(sub)
        }
        return cleanRidingPos(optCleanString(cur, "carComposition"))
    }

    private fun parseMinutes(s: String): Int {
        if (s.isEmpty()) return 0
        val hm = Regex("(\\d+)時間\\s*(\\d+)分").find(s)
        if (hm != null) {
            return (hm.groupValues[1].toIntOrNull() ?: 0) * 60 + (hm.groupValues[2].toIntOrNull() ?: 0)
        }
        val hOnly = Regex("(\\d+)時間").find(s)
        val mOnly = Regex("(\\d+)分").find(s)
        if (hOnly != null || mOnly != null) {
            return (hOnly?.groupValues?.get(1)?.toIntOrNull() ?: 0) * 60 +
                (mOnly?.groupValues?.get(1)?.toIntOrNull() ?: 0)
        }
        return s.trim().toIntOrNull() ?: 0
    }

    private fun diffHmMinutes(dep: String, arr: String): Int {
        val dm = Regex("(\\d{2}):(\\d{2})").find(dep) ?: return 0
        val am = Regex("(\\d{2}):(\\d{2})").find(arr) ?: return 0
        val dMin = dm.groupValues[1].toInt() * 60 + dm.groupValues[2].toInt()
        var aMin = am.groupValues[1].toInt() * 60 + am.groupValues[2].toInt()
        if (aMin < dMin) aMin += 1440
        return aMin - dMin
    }

    private fun cleanTrack(raw: String): String {
        val s = cleanInline(raw).replace("発", "").replace("着", "").trim()
        if (s.isEmpty()) return ""
        return if (Regex("^\\d+$").matches(s)) "${s}番線" else s
    }

    private fun cleanRidingPos(raw: String): String {
        return cleanInline(raw).replace("乗車位置：", "").replace("乗車位置:", "").trim()
    }

    private fun stripHtml(s: String): String {
        return decodeEntities(s.replace(Regex("<[^>]+>"), " "))
    }

    private fun decodeEntities(s: String): String {
        return s.replace("&nbsp;", " ")
            .replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&#39;", "'")
            .replace("&rarr;", "→")
    }

    private fun cleanInline(s: String): String {
        return decodeEntities(s).replace(Regex("[\\r\\n\\t]+"), " ").replace(Regex("\\s{2,}"), " ").trim()
    }

    private fun httpGet(urlStr: String, maxBytes: Int, timeoutMs: Int): String? {
        val conn = (URL(urlStr).openConnection() as HttpURLConnection).apply {
            instanceFollowRedirects = true
            requestMethod = "GET"
            connectTimeout = 5000
            readTimeout = timeoutMs
            useCaches = false
            setRequestProperty("Accept-Encoding", "gzip")
            setRequestProperty("Accept-Language", "ja-JP,ja;q=0.9")
            setRequestProperty("User-Agent", UA_DESKTOP)
        }
        return try {
            if (conn.responseCode != 200) return null
            val rawStream: InputStream = conn.inputStream ?: return null
            val enc = conn.contentEncoding?.lowercase(Locale.US) ?: ""
            val decoded = if (enc.contains("gzip")) GZIPInputStream(rawStream) else rawStream
            val bytes = decoded.use { ins ->
                val bos = ByteArrayOutputStream(16384)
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
            bytes.toString(Charsets.UTF_8)
        } catch (_: Exception) {
            null
        } finally {
            conn.disconnect()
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
            hostSummary = "transit(err)"
        )
    }
}
