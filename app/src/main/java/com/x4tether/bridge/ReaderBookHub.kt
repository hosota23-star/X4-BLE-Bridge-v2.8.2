package com.x4tether.bridge

import android.content.Context
import android.net.Uri
import android.provider.OpenableColumns
import org.json.JSONArray
import org.json.JSONObject
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.InputStream
import java.net.HttpURLConnection
import java.net.URL
import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.Charset
import java.nio.charset.CodingErrorAction
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import java.util.zip.GZIPInputStream
import java.util.zip.ZipInputStream

/**
 * Smartphone-side EPUB / TXT Bookshelf & Gemini AI Engine (`https://x4local.reader/...`)
 * for X4 Pro's `InkReader` app.
 *
 * Capabilities:
 *  1. Native `.epub` (OPF spine + NCX/Nav TOC + XHTML `<ruby>` -> `漢字《かんじ》`) & `.txt` (UTF-8 / Shift_JIS auto-detect) importer
 *  2. 8,000-char paragraph-aligned chunk server for fast zlib BLE transfer & offline X4 caching
 *  3. Long-Press AI Contextual Lookup & Google-Search-Grounded Research (`gemini-2.5-flash` + Wikipedia fallback)
 *  4. Strictly Spoiler-Free "Story So Far & Characters" Recap (`ai_recap`) up to exact reading offset
 */
object ReaderBookHub {

    private const val PREFS_NAME = "x4_reader_prefs"
    private const val KEY_GEMINI_API = "gemini_api_key"
    private const val BOOKS_DIR = "reader_books"
    private const val CHUNK_TARGET_CHARS = 7500
    private const val UA_BROWSER =
        "Mozilla/5.0 (Linux; Android 15; Pixel) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Mobile Safari/537.36"

    @Volatile
    private var appCtx: Context? = null

    private val aiCache = ConcurrentHashMap<String, CachedText>()

    private data class CachedText(val tsMs: Long, val answer: String, val src: String)

    data class TocEntry(
        val title: String,
        val chunkIdx: Int,
        val charOffset: Int
    )

    data class BookMeta(
        val id: String,
        val title: String,
        val author: String,
        val chunkCount: Int,
        val totalChars: Int,
        val addedSec: Long,
        val toc: List<TocEntry>
    )

    fun init(context: Context) {
        if (appCtx == null) {
            appCtx = context.applicationContext
        }
    }

    fun getGeminiApiKey(context: Context? = appCtx): String {
        val ctx = context ?: return ""
        return ctx.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .getString(KEY_GEMINI_API, "")?.trim() ?: ""
    }

    fun setGeminiApiKey(context: Context, apiKey: String) {
        init(context)
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
            .edit()
            .putString(KEY_GEMINI_API, apiKey.trim())
            .apply()
    }

    fun getBookCount(context: Context? = appCtx): Int {
        val ctx = context ?: return 0
        val root = File(ctx.filesDir, BOOKS_DIR)
        if (!root.exists()) return 0
        return root.listFiles()?.count { it.isDirectory && File(it, "meta.json").exists() } ?: 0
    }

    // =========================================================================
    // EPUB & TXT Importer from Android Storage Access Framework (`Uri`)
    // =========================================================================

    fun importBookFromUri(context: Context, uri: Uri): BookMeta {
        init(context)
        val fileName = queryDisplayName(context, uri).ifEmpty { "book.txt" }
        val rawBytes = context.contentResolver.openInputStream(uri)?.use { ins ->
            readBoundedBytes(ins, 32 * 1024 * 1024) // up to 32 MB EPUB/TXT
        } ?: throw IllegalArgumentException("ファイルを開けませんでした")

        if (rawBytes.isEmpty()) {
            throw IllegalArgumentException("ファイルが空です")
        }

        val isZipEpub = fileName.lowercase(Locale.US).endsWith(".epub") ||
            (rawBytes.size >= 4 && rawBytes[0] == 0x50.toByte() && rawBytes[1] == 0x4B.toByte())

        return if (isZipEpub) {
            importEpubBytes(context, fileName, rawBytes)
        } else {
            importTxtBytes(context, fileName, rawBytes)
        }
    }

    private fun importEpubBytes(context: Context, fallbackFileName: String, zipBytes: ByteArray): BookMeta {
        val entries = LinkedHashMap<String, ByteArray>()
        ZipInputStream(ByteArrayInputStream(zipBytes)).use { zis ->
            while (true) {
                val ze = zis.nextEntry ?: break
                if (!ze.isDirectory) {
                    val normName = ze.name.replace('\\', '/').trimStart('/')
                    val lower = normName.lowercase(Locale.US)
                    // Only load XML/OPF/NCX/XHTML/HTML/TXT entries in memory (skip huge embedded images/fonts!)
                    if (lower.endsWith(".xml") || lower.endsWith(".opf") || lower.endsWith(".ncx") ||
                        lower.endsWith(".xhtml") || lower.endsWith(".html") || lower.endsWith(".htm") ||
                        lower.endsWith(".txt")
                    ) {
                        entries[normName] = readBoundedBytes(zis, 4 * 1024 * 1024)
                    }
                }
                zis.closeEntry()
            }
        }

        // 1. Locate OPF via META-INF/container.xml
        var opfPath = ""
        val containerBytes = entries["META-INF/container.xml"]
        if (containerBytes != null) {
            val containerXml = containerBytes.toString(Charsets.UTF_8)
            val m = Regex("full-path\\s*=\\s*[\"']([^\"']+)[\"']", RegexOption.IGNORE_CASE).find(containerXml)
            if (m != null) {
                opfPath = m.groupValues[1].trimStart('/')
            }
        }
        if (opfPath.isEmpty() || !entries.containsKey(opfPath)) {
            opfPath = entries.keys.firstOrNull { it.lowercase(Locale.US).endsWith(".opf") } ?: ""
        }

        var bookTitle = fallbackFileName.replace(Regex("\\.[^.]+$"), "")
        var bookAuthor = ""
        val spinePaths = ArrayList<String>()
        val hrefToTitle = LinkedHashMap<String, String>()

        if (opfPath.isNotEmpty() && entries.containsKey(opfPath)) {
            val opfDir = opfPath.substringBeforeLast('/', "").let { if (it.isEmpty()) "" else "$it/" }
            val opfXml = decodeSmartText(entries[opfPath] ?: ByteArray(0))

            Regex("<dc:title[^>]*>([\\s\\S]*?)</dc:title>", RegexOption.IGNORE_CASE).find(opfXml)?.let {
                val t = cleanInline(stripTags(it.groupValues[1]))
                if (t.isNotEmpty()) bookTitle = t
            }
            Regex("<dc:creator[^>]*>([\\s\\S]*?)</dc:creator>", RegexOption.IGNORE_CASE).find(opfXml)?.let {
                val a = cleanInline(stripTags(it.groupValues[1]))
                if (a.isNotEmpty()) bookAuthor = a
            }

            // Manifest id -> resolved path
            val manifestMap = LinkedHashMap<String, String>()
            var ncxPath = ""
            var navPath = ""
            val itemRe = Regex("<item\\b([^>]+?)/?>", RegexOption.IGNORE_CASE)
            for (im in itemRe.findAll(opfXml)) {
                val attrs = im.groupValues[1]
                val id = extractXmlAttr(attrs, "id")
                val hrefRaw = Uri.decode(extractXmlAttr(attrs, "href"))
                val media = extractXmlAttr(attrs, "media-type").lowercase(Locale.US)
                val props = extractXmlAttr(attrs, "properties").lowercase(Locale.US)
                if (id.isNotEmpty() && hrefRaw.isNotEmpty()) {
                    val resolved = normalizeZipPath(opfDir + hrefRaw)
                    manifestMap[id] = resolved
                    if (media.contains("ncx") || resolved.lowercase(Locale.US).endsWith(".ncx")) {
                        ncxPath = resolved
                    }
                    if (props.contains("nav")) {
                        navPath = resolved
                    }
                }
            }

            // Parse TOC (NCX or EPUB3 Nav)
            if (ncxPath.isNotEmpty() && entries.containsKey(ncxPath)) {
                val ncxDir = ncxPath.substringBeforeLast('/', "").let { if (it.isEmpty()) "" else "$it/" }
                val ncxXml = decodeSmartText(entries[ncxPath] ?: ByteArray(0))
                val navPtRe = Regex("<navPoint\\b[\\s\\S]*?<navLabel>[\\s\\S]*?<text>([\\s\\S]*?)</text>[\\s\\S]*?<content\\b[^>]*src=[\"']([^\"'#]+)", RegexOption.IGNORE_CASE)
                for (nm in navPtRe.findAll(ncxXml)) {
                    val lbl = cleanInline(stripTags(nm.groupValues[1]))
                    val src = normalizeZipPath(ncxDir + Uri.decode(nm.groupValues[2]))
                    if (lbl.isNotEmpty() && src.isNotEmpty() && !hrefToTitle.containsKey(src)) {
                        hrefToTitle[src] = lbl
                    }
                }
            }
            if (hrefToTitle.isEmpty() && navPath.isNotEmpty() && entries.containsKey(navPath)) {
                val navDir = navPath.substringBeforeLast('/', "").let { if (it.isEmpty()) "" else "$it/" }
                val navXml = decodeSmartText(entries[navPath] ?: ByteArray(0))
                val aRe = Regex("<a\\b[^>]*href=[\"']([^\"'#]+)[^\"']*[\"'][^>]*>([\\s\\S]*?)</a>", RegexOption.IGNORE_CASE)
                for (am in aRe.findAll(navXml)) {
                    val src = normalizeZipPath(navDir + Uri.decode(am.groupValues[1]))
                    val lbl = cleanInline(stripTags(am.groupValues[2]))
                    if (lbl.isNotEmpty() && src.isNotEmpty() && !hrefToTitle.containsKey(src)) {
                        hrefToTitle[src] = lbl
                    }
                }
            }

            // Spine order
            val refRe = Regex("<itemref\\b([^>]+?)/?>", RegexOption.IGNORE_CASE)
            for (rm in refRe.findAll(opfXml)) {
                val idref = extractXmlAttr(rm.groupValues[1], "idref")
                val linear = extractXmlAttr(rm.groupValues[1], "linear").lowercase(Locale.US)
                if (linear == "no") continue
                val target = manifestMap[idref]
                if (target != null && entries.containsKey(target)) {
                    spinePaths.add(target)
                }
            }
        }

        if (spinePaths.isEmpty()) {
            entries.keys.filter {
                val l = it.lowercase(Locale.US)
                (l.endsWith(".xhtml") || l.endsWith(".html") || l.endsWith(".htm")) && !l.contains("nav") && !l.contains("toc")
            }.sorted().forEach { spinePaths.add(it) }
        }

        val chapters = ArrayList<Pair<String, String>>()
        for (sp in spinePaths) {
            val rawHtml = decodeSmartText(entries[sp] ?: continue)
            val chText = xhtmlToReaderText(rawHtml)
            if (chText.isBlank()) continue
            var chTitle = hrefToTitle[sp] ?: ""
            if (chTitle.isEmpty()) {
                val hMatch = Regex("<h[1-3][^>]*>([\\s\\S]*?)</h[1-3]>", RegexOption.IGNORE_CASE).find(rawHtml)
                if (hMatch != null) {
                    chTitle = cleanInline(stripTags(hMatch.groupValues[1])).take(40)
                }
            }
            chapters.add(Pair(chTitle, chText))
        }

        if (chapters.isEmpty()) {
            throw IllegalArgumentException("EPUBから本文テキストを抽出できませんでした")
        }
        return saveChunkedBook(context, bookTitle, bookAuthor, chapters)
    }

    private fun importTxtBytes(context: Context, fileName: String, rawBytes: ByteArray): BookMeta {
        val rawText = decodeSmartText(rawBytes)
        val cleanTitle = fileName.replace(Regex("\\.[^.]+$"), "").trim().ifEmpty { "無題のテキスト" }

        var author = ""
        val lines = rawText.replace("\r\n", "\n").replace('\r', '\n').split('\n')
        if (lines.size >= 2 && lines[0].trim().length in 1..40 && lines[1].trim().length in 1..24) {
            // Aozora Bunko files commonly start with Line 1 = Title, Line 2 = Author
            val l1 = lines[1].trim()
            if (!l1.contains("。") && !l1.startsWith("-----")) {
                author = l1
            }
        }

        // Convert Aozora Bunko stage notes cleanly while preserving ruby `漢字《かんじ》`
        val bodySb = StringBuilder(rawText.length)
        val chapters = ArrayList<Pair<String, String>>()
        var currentTitle = ""
        var skipAozoraHeader = false
        var dashBlockCount = 0

        for (idx in lines.indices) {
            var ln = lines[idx]
            if (idx < 40 && ln.startsWith("--------------------------------------------------")) {
                dashBlockCount++
                skipAozoraHeader = (dashBlockCount == 1)
                continue
            }
            if (skipAozoraHeader) continue

            // Extract chapter heading from Aozora `［＃「...」は大見出し/中見出し］` or `第X章`
            val headingNote = Regex("［＃「([^」]+)」は(?:大|中)見出し］").find(ln)
            if (headingNote != null) {
                if (bodySb.isNotEmpty()) {
                    chapters.add(Pair(currentTitle, bodySb.toString().trim()))
                    bodySb.setLength(0)
                }
                currentTitle = headingNote.groupValues[1].trim()
            }
            ln = ln.replace(Regex("［＃[^］]*］"), "")
            val trimmed = ln.trim()
            if (Regex("^(?:第[0-9０-９一二三四五六七八九十百]+[章話節編幕]|プロローグ|エピローグ|序章|終章)(?:[\\s　].*)?$").matches(trimmed) &&
                trimmed.length <= 36 && bodySb.length >= 400
            ) {
                chapters.add(Pair(currentTitle, bodySb.toString().trim()))
                bodySb.setLength(0)
                currentTitle = trimmed
            }
            bodySb.append(ln).append('\n')
        }
        if (bodySb.isNotBlank()) {
            chapters.add(Pair(currentTitle, bodySb.toString().trim()))
        }
        if (chapters.isEmpty()) {
            throw IllegalArgumentException("テキストが空です")
        }
        return saveChunkedBook(context, cleanTitle, author, chapters)
    }

    private fun saveChunkedBook(
        context: Context,
        title: String,
        author: String,
        chapters: List<Pair<String, String>>
    ): BookMeta {
        val chunks = ArrayList<String>()
        val toc = ArrayList<TocEntry>()
        var curBuf = StringBuilder()
        var totalChars = 0

        for ((chTitle, chBody) in chapters) {
            if (chBody.isBlank()) continue
            // Start major chapters cleanly or record exact offset inside current chunk
            if (curBuf.length >= CHUNK_TARGET_CHARS / 2 && chTitle.isNotEmpty()) {
                chunks.add(curBuf.toString())
                curBuf = StringBuilder()
            }
            if (chTitle.isNotEmpty()) {
                toc.add(TocEntry(title = chTitle.take(42), chunkIdx = chunks.size, charOffset = curBuf.length))
            }
            val paras = chBody.split('\n')
            for (p in paras) {
                if (curBuf.length + p.length + 1 > CHUNK_TARGET_CHARS && curBuf.isNotEmpty()) {
                    chunks.add(curBuf.toString())
                    curBuf = StringBuilder()
                }
                if (p.length > CHUNK_TARGET_CHARS) {
                    var pos = 0
                    while (pos < p.length) {
                        val end = (pos + CHUNK_TARGET_CHARS).coerceAtMost(p.length)
                        curBuf.append(p.substring(pos, end))
                        if (end < p.length) {
                            chunks.add(curBuf.toString())
                            curBuf = StringBuilder()
                        }
                        pos = end
                    }
                    curBuf.append('\n')
                } else {
                    curBuf.append(p).append('\n')
                }
                totalChars += p.length + 1
            }
            curBuf.append('\n')
        }
        if (curBuf.isNotEmpty()) {
            chunks.add(curBuf.toString())
        }
        if (chunks.isEmpty()) {
            chunks.add("(本文なし)")
        }
        if (toc.isEmpty()) {
            toc.add(TocEntry(title = "冒頭", chunkIdx = 0, charOffset = 0))
        }

        val bookId = "b" + ((title + "|" + author).hashCode().toLong() and 0x7FFF_FFFFL).toString(16)
        val bookDir = File(File(context.filesDir, BOOKS_DIR), bookId)
        if (bookDir.exists()) {
            bookDir.deleteRecursively()
        }
        bookDir.mkdirs()

        for (i in chunks.indices) {
            File(bookDir, "chunk_$i.txt").writeText(chunks[i], Charsets.UTF_8)
        }

        val nowSec = (System.currentTimeMillis() / 1000L).coerceAtMost(0x7FFF_FFFFL)
        val tocArr = JSONArray()
        for (te in toc.take(80)) {
            tocArr.put(JSONObject().apply {
                put("title", te.title)
                put("chunk", te.chunkIdx)
                put("off", te.charOffset)
            })
        }
        val metaObj = JSONObject().apply {
            put("id", bookId)
            put("title", title.take(80))
            put("author", author.take(50))
            put("chunkCount", chunks.size)
            put("totalChars", totalChars)
            put("addedSec", nowSec)
            put("toc", tocArr)
        }
        File(bookDir, "meta.json").writeText(metaObj.toString(), Charsets.UTF_8)

        TetherBleService.appendLog(context, "Imported book [$title]: ${chunks.size} chunks (${totalChars} chars)")
        return BookMeta(
            id = bookId,
            title = title.take(80),
            author = author.take(50),
            chunkCount = chunks.size,
            totalChars = totalChars,
            addedSec = nowSec,
            toc = toc.take(80)
        )
    }

    // =========================================================================
    // Local BLE HTTP Endpoints (`https://x4local.reader/...`)
    // =========================================================================

    fun executeLocalReaderUrl(
        urlStr: String,
        method: String,
        reqBody: String,
        wantZlib: Boolean,
        isCancelled: () -> Boolean
    ): HttpProxyEngine.ProxyResponse {
        return try {
            val uri = Uri.parse(urlStr)
            val path = (uri.path ?: "").lowercase(Locale.US)
            val action = (uri.getQueryParameter("action") ?: "").lowercase(Locale.US)

            val outBytes = when {
                path.startsWith("/books") || action == "books" -> handleListBooks()
                path.startsWith("/book_meta") || action == "book_meta" -> {
                    handleBookMeta(uri.getQueryParameter("id") ?: "")
                }
                path.startsWith("/book_chunk") || action == "book_chunk" -> {
                    val id = uri.getQueryParameter("id") ?: ""
                    val idx = uri.getQueryParameter("idx")?.toIntOrNull() ?: 0
                    handleBookChunk(id, idx)
                }
                path.startsWith("/delete_book") || action == "delete_book" -> {
                    handleDeleteBook(uri.getQueryParameter("id") ?: "")
                }
                path.startsWith("/ai_lookup") || action == "ai_lookup" -> {
                    handleAiLookup(method, reqBody, uri, isCancelled)
                }
                path.startsWith("/ai_recap") || action == "ai_recap" -> {
                    handleAiRecap(method, reqBody, isCancelled)
                }
                else -> errorJsonBytes("Unknown reader endpoint: $path")
            }
            wrapPayload(outBytes, wantZlib, "reader")
        } catch (e: Exception) {
            wrapPayload(errorJsonBytes("${e.javaClass.simpleName}: ${e.message ?: "reader error"}"), false, "reader(err)")
        }
    }

    private fun handleListBooks(): ByteArray {
        val ctx = appCtx ?: return errorJsonBytes("Bridge context not initialized")
        val root = File(ctx.filesDir, BOOKS_DIR)
        val booksArr = JSONArray()
        if (root.exists()) {
            val metas = root.listFiles()
                ?.filter { it.isDirectory && File(it, "meta.json").exists() }
                ?.mapNotNull { dir ->
                    try {
                        JSONObject(File(dir, "meta.json").readText(Charsets.UTF_8))
                    } catch (_: Exception) {
                        null
                    }
                }
                ?.sortedByDescending { it.optLong("addedSec", 0L) }
                ?: emptyList()

            for (m in metas) {
                booksArr.put(JSONObject().apply {
                    put("id", m.optString("id"))
                    put("title", m.optString("title"))
                    put("author", m.optString("author"))
                    put("chunkCount", m.optInt("chunkCount", 1))
                    put("totalChars", m.optInt("totalChars", 0))
                })
            }
        }
        return JSONObject().apply {
            put("ok", true)
            put("ver", "1.0")
            put("geminiReady", getGeminiApiKey(ctx).isNotEmpty())
            put("books", booksArr)
        }.toString().toByteArray(Charsets.UTF_8)
    }

    private fun handleBookMeta(bookId: String): ByteArray {
        val ctx = appCtx ?: return errorJsonBytes("Bridge context not initialized")
        val cleanId = sanitizeId(bookId)
        val metaFile = File(File(File(ctx.filesDir, BOOKS_DIR), cleanId), "meta.json")
        if (!metaFile.exists()) return errorJsonBytes("本が見つかりません: $cleanId")
        val obj = JSONObject(metaFile.readText(Charsets.UTF_8)).apply {
            put("ok", true)
        }
        return obj.toString().toByteArray(Charsets.UTF_8)
    }

    private fun handleBookChunk(bookId: String, idx: Int): ByteArray {
        val ctx = appCtx ?: return errorJsonBytes("Bridge context not initialized")
        val cleanId = sanitizeId(bookId)
        val dir = File(File(ctx.filesDir, BOOKS_DIR), cleanId)
        val metaFile = File(dir, "meta.json")
        val chunkFile = File(dir, "chunk_$idx.txt")
        if (!metaFile.exists() || !chunkFile.exists()) {
            return errorJsonBytes("チャンクが見つかりません ($cleanId #$idx)")
        }
        val meta = JSONObject(metaFile.readText(Charsets.UTF_8))
        val text = chunkFile.readText(Charsets.UTF_8)
        return JSONObject().apply {
            put("ok", true)
            put("id", cleanId)
            put("idx", idx)
            put("chunkCount", meta.optInt("chunkCount", 1))
            put("text", text)
        }.toString().toByteArray(Charsets.UTF_8)
    }

    private fun handleDeleteBook(bookId: String): ByteArray {
        val ctx = appCtx ?: return errorJsonBytes("Bridge context not initialized")
        val cleanId = sanitizeId(bookId)
        if (cleanId.isNotEmpty()) {
            File(File(ctx.filesDir, BOOKS_DIR), cleanId).deleteRecursively()
        }
        return JSONObject().apply { put("ok", true) }.toString().toByteArray(Charsets.UTF_8)
    }

    // =========================================================================
    // Long-Press AI Contextual Search & Spoiler-Free Recap (Gemini + Wiki Fallback)
    // =========================================================================

    private fun handleAiLookup(
        method: String,
        reqBody: String,
        uri: Uri,
        isCancelled: () -> Boolean
    ): ByteArray {
        var mode = uri.getQueryParameter("mode") ?: "explain"
        var term = uri.getQueryParameter("term") ?: ""
        var contextSnippet = uri.getQueryParameter("context") ?: ""
        var bookTitle = uri.getQueryParameter("bookTitle") ?: ""
        var clientKey = ""

        if (method == "POST" && reqBody.isNotBlank()) {
            try {
                val b = JSONObject(reqBody)
                mode = b.optString("mode", mode)
                term = b.optString("term", term)
                contextSnippet = b.optString("context", contextSnippet)
                bookTitle = b.optString("bookTitle", bookTitle)
                clientKey = b.optString("apiKey", "")
            } catch (_: Exception) {
            }
        }
        term = term.trim()
        if (term.isEmpty()) return errorJsonBytes("検索語句が空です")

        val apiKey = clientKey.trim().ifEmpty { getGeminiApiKey() }
        val cacheKey = "lookup|$mode|$term|${contextSnippet.take(80)}|${apiKey.isNotEmpty()}"
        val cached = aiCache[cacheKey]
        if (cached != null && (System.currentTimeMillis() - cached.tsMs) in 0..600_000L) {
            return JSONObject().apply {
                put("ok", true)
                put("term", term)
                put("mode", mode)
                put("src", cached.src)
                put("answer", cached.answer)
            }.toString().toByteArray(Charsets.UTF_8)
        }

        if (apiKey.isNotEmpty()) {
            val titleNote = if (bookTitle.isNotEmpty()) "書籍『$bookTitle』の読書中です。" else "読書中です。"
            val ctxNote = if (contextSnippet.isNotEmpty()) "\n【前後の文脈】\n「${contextSnippet.take(260)}」\n" else ""

            val prompt = when (mode) {
                "search" -> {
                    "$titleNote\n調べたい語句:「$term」$ctxNote\n" +
                        "Google検索の最新情報や史実・専門知識に基づき、「$term」について電子ペーパーで読みやすいよう簡潔（250〜380文字程度、箇条書き可、Markdown記号の**は使わない）に解説してください。"
                }
                "translate" -> {
                    "$titleNote\n対象テキスト:「$term」$ctxNote\n" +
                        "この語句・文が外国語であれば自然な日本語訳と重要語彙の解説を、日本語の古文・文語・難解表現であれば分かりやすい現代語訳とニュアンスを、簡潔（250文字程度、**記号なし）に示してください。"
                }
                "deep" -> {
                    "$titleNote\n対象語句:「$term」$ctxNote\n" +
                        "専門知識がない人にも直感的にイメージできるよう、身近な例え話を使って「$term」を噛み砕いて300文字以内で解説してください（**記号は使わないこと）。"
                }
                else -> {
                    "$titleNote\n長押しされた語句:「$term」$ctxNote\n" +
                        "以下の2点を簡潔（合計220〜340文字程度、Markdownの**記号は使わない）に教えてください。物語の先のネタバレは絶対に含めないでください。\n" +
                        "1. 【読みと基本的な意味】\n" +
                        "2. 【この文脈での意味・背景】"
                }
            }

            val useSearchGrounding = (mode == "search")
            val gemRes = callGeminiGenerate(apiKey, prompt, useSearchGrounding, isCancelled)
            if (gemRes.first) {
                val srcLabel = if (useSearchGrounding) "Gemini+Google検索" else "Gemini AI"
                aiCache[cacheKey] = CachedText(System.currentTimeMillis(), gemRes.second, srcLabel)
                return JSONObject().apply {
                    put("ok", true)
                    put("term", term)
                    put("mode", mode)
                    put("src", srcLabel)
                    put("answer", gemRes.second)
                }.toString().toByteArray(Charsets.UTF_8)
            }
            // If Gemini failed with invalid key / quota, surface clear hint alongside Wiki fallback!
            val wikiFallback = lookupWikipediaSummary(term)
            val combined = if (wikiFallback.isNotEmpty()) {
                "$wikiFallback\n\n(※Geminiエラー: ${gemRes.second})"
            } else {
                "Gemini API エラー: ${gemRes.second}"
            }
            return JSONObject().apply {
                put("ok", true)
                put("term", term)
                put("mode", mode)
                put("src", "Wikipedia(代替)")
                put("answer", combined)
            }.toString().toByteArray(Charsets.UTF_8)
        }

        // Zero-API-Key fallback: Wikipedia Japanese + English REST summary
        val wiki = lookupWikipediaSummary(term)
        val ans = if (wiki.isNotEmpty()) {
            "$wiki\n\n※スマホの X4 BLE Bridge で Gemini APIキー(無料枠可)を設定すると、文脈解説・現代語訳・AI検索が有効になります。"
        } else {
            "Wikipediaで「$term」の項目が見つかりませんでした。\nスマホの X4 BLE Bridge で Gemini APIキーを設定すると、熟語・文脈・文章全体のAI解説が利用できます。"
        }
        return JSONObject().apply {
            put("ok", true)
            put("term", term)
            put("mode", mode)
            put("src", "Wikipedia辞書")
            put("answer", ans)
        }.toString().toByteArray(Charsets.UTF_8)
    }

    private fun handleAiRecap(
        method: String,
        reqBody: String,
        isCancelled: () -> Boolean
    ): ByteArray {
        if (method != "POST" || reqBody.isBlank()) {
            return errorJsonBytes("リクエスト本文が空です")
        }
        val b = JSONObject(reqBody)
        val bookId = sanitizeId(b.optString("bookId", ""))
        val bookTitle = b.optString("bookTitle", "読書中の本")
        val uptoChunk = b.optInt("uptoChunk", 0).coerceAtLeast(0)
        val uptoOffset = b.optInt("uptoOffset", 0).coerceAtLeast(0)
        val recentText = b.optString("recentText", "")
        val clientKey = b.optString("apiKey", "").trim()

        val apiKey = clientKey.ifEmpty { getGeminiApiKey() }
        if (apiKey.isEmpty()) {
            return JSONObject().apply {
                put("ok", true)
                put("src", "案内")
                put("answer", "「ここまでのあらすじ・登場人物整理」を使うには、スマホの X4 BLE Bridge で「Set Gemini API Key」から Google AI Studio の Gemini APIキー（無料枠可）を設定してください。")
            }.toString().toByteArray(Charsets.UTF_8)
        }

        // Gather strictly spoiler-free text ONLY BEFORE (uptoChunk, uptoOffset)!
        val excerptSb = StringBuilder()
        val ctx = appCtx
        if (ctx != null && bookId.isNotEmpty()) {
            val dir = File(File(ctx.filesDir, BOOKS_DIR), bookId)
            if (dir.exists()) {
                // Sample opening + evenly spaced excerpts from earlier chunks + current chunk strictly up to uptoOffset!
                val sampleIndices = LinkedHashSet<Int>()
                sampleIndices.add(0)
                if (uptoChunk >= 2) sampleIndices.add(uptoChunk / 2)
                if (uptoChunk >= 1) sampleIndices.add(uptoChunk - 1)
                for (cIdx in sampleIndices) {
                    if (cIdx < uptoChunk) {
                        val cf = File(dir, "chunk_$cIdx.txt")
                        if (cf.exists()) {
                            val raw = cf.readText(Charsets.UTF_8)
                            excerptSb.append("【前半抜粋 #${cIdx + 1}】\n")
                                .append(raw.take(1400))
                                .append("\n\n")
                        }
                    }
                }
                val curFile = File(dir, "chunk_$uptoChunk.txt")
                if (curFile.exists()) {
                    val curRaw = curFile.readText(Charsets.UTF_8)
                    val safeEnd = uptoOffset.coerceIn(0, curRaw.length)
                    if (safeEnd > 0) {
                        excerptSb.append("【直前までの本文】\n")
                            .append(curRaw.substring(0, safeEnd).takeLast(2600))
                    }
                }
            }
        }
        if (excerptSb.isEmpty() && recentText.isNotEmpty()) {
            excerptSb.append("【現在地までの本文】\n").append(recentText.takeLast(3600))
        }
        if (excerptSb.isBlank()) {
            return JSONObject().apply {
                put("ok", true)
                put("src", "Gemini AI")
                put("answer", "まだ読了済みの本文が短いため、もう少し読み進めてから実行してください。")
            }.toString().toByteArray(Charsets.UTF_8)
        }

        val prompt = "書籍『$bookTitle』を途中まで読んでいます。以下の【現在地より前の本文】のみを根拠にして、数日ぶりに読書を再開する読者のために整理してください。\n" +
            "【絶対ルール】与えられた本文より先の展開の推測や、既知の作品であってもこの地点より先のネタバレは絶対に書かないでください。Markdownの太字記号(**)は使わないでください。\n\n" +
            "1. 【ここまでのあらすじ】（3〜4項目で簡潔に）\n" +
            "2. 【ここまでの主な登場人物・キーワード】\n\n" +
            excerptSb.toString().take(6500)

        val gemRes = callGeminiGenerate(apiKey, prompt, false, isCancelled)
        return JSONObject().apply {
            put("ok", true)
            put("src", if (gemRes.first) "Gemini AI (ネタバレ防止)" else "エラー")
            put("answer", gemRes.second)
        }.toString().toByteArray(Charsets.UTF_8)
    }

    @Volatile
    private var cachedModelsKeyHash: Int = 0

    @Volatile
    private var cachedModelsTsMs: Long = 0L

    @Volatile
    private var cachedFlashModels: List<String> = emptyList()

    private fun discoverActiveFlashModels(apiKey: String): List<String> {
        val kh = apiKey.hashCode()
        val now = System.currentTimeMillis()
        if (kh == cachedModelsKeyHash && cachedFlashModels.isNotEmpty() && (now - cachedModelsTsMs) in 0..21_600_000L) {
            return cachedFlashModels
        }
        val fallback = listOf("gemini-3.5-flash-lite", "gemini-2.5-flash-lite", "gemini-2.5-flash")
        val listUrl = "https://generativelanguage.googleapis.com/v1beta/models?key=${Uri.encode(apiKey)}"
        val raw = httpGetStr(listUrl, 262144, 8000) ?: return fallback
        return try {
            val arr = JSONObject(raw).optJSONArray("models") ?: return fallback
            val scored = ArrayList<Pair<Int, String>>()
            val blockedTokens = listOf(
                "1.0", "1.5", "2.0", "embedding", "imagen", "veo", "tts", "audio",
                "live", "vision", "robotics", "computer-use", "aqa", "gemma", "learnlm"
            )
            for (i in 0 until arr.length()) {
                val m = arr.optJSONObject(i) ?: continue
                val fullName = m.optString("name", "")
                if (!fullName.startsWith("models/gemini-")) continue
                val shortId = fullName.removePrefix("models/")
                val lower = shortId.lowercase(Locale.US)
                if (blockedTokens.any { lower.contains(it) }) continue

                val methods = m.optJSONArray("supportedGenerationMethods")
                var canGen = false
                if (methods != null) {
                    for (j in 0 until methods.length()) {
                        if (methods.optString(j) == "generateContent") {
                            canGen = true
                            break
                        }
                    }
                }
                if (!canGen) continue

                var score = 100
                if (lower.contains("flash")) score += 500
                if (!lower.contains("preview") && !lower.contains("exp")) score += 80
                if (lower.contains("3.8") || lower.contains("3.6") || lower.contains("3.5") || lower.startsWith("gemini-3")) score += 160
                if (lower.contains("4")) score += 180
                if (lower.contains("2.5")) score += 110
                if (!lower.contains("lite")) score += 25
                scored.add(Pair(score, shortId))
            }
            scored.sortByDescending { it.first }
            val picked = scored.map { it.second }.distinct().take(4)
            if (picked.isNotEmpty()) {
                cachedModelsKeyHash = kh
                cachedModelsTsMs = now
                cachedFlashModels = picked
                picked
            } else {
                fallback
            }
        } catch (_: Exception) {
            fallback
        }
    }

    private fun callGeminiGenerate(
        apiKey: String,
        prompt: String,
        withGoogleSearch: Boolean,
        isCancelled: () -> Boolean
    ): Pair<Boolean, String> {
        val discovered = discoverActiveFlashModels(apiKey)
        val attempts = ArrayList<Pair<String, Boolean>>()
        if (withGoogleSearch) {
            // Try primary Flash model with Google Search grounding, then fallback without grounding across top models
            attempts.add(Pair(discovered.first(), true))
        }
        for (m in discovered.take(3)) {
            attempts.add(Pair(m, false))
        }

        var lastErr = "応答なし"
        for ((modelName, useGround) in attempts) {
            if (isCancelled()) return Pair(false, "キャンセルされました")
            val endpoint = "https://generativelanguage.googleapis.com/v1beta/models/$modelName:generateContent?key=${Uri.encode(apiKey)}"
            val payload = JSONObject().apply {
                put("contents", JSONArray().put(
                    JSONObject().put("parts", JSONArray().put(JSONObject().put("text", prompt)))
                ))
                if (useGround) {
                    put("tools", JSONArray().put(JSONObject().put("google_search", JSONObject())))
                }
                put("generationConfig", JSONObject().apply {
                    put("maxOutputTokens", 2048)
                })
            }

            val (code, respBody) = httpPostJson(endpoint, payload.toString(), 22000)
            if (code == 200 && respBody != null) {
                try {
                    val root = JSONObject(respBody)
                    val cand0 = root.optJSONArray("candidates")?.optJSONObject(0)
                    val parts = cand0?.optJSONObject("content")?.optJSONArray("parts")
                    val sb = StringBuilder()
                    if (parts != null) {
                        for (i in 0 until parts.length()) {
                            val pObj = parts.optJSONObject(i) ?: continue
                            if (pObj.optBoolean("thought", false)) continue
                            val t = pObj.optString("text", "")
                            if (t.isNotEmpty()) sb.append(t)
                        }
                    }
                    var cleaned = sb.toString()
                        .replace("**", "")
                        .replace(Regex("^#+\\s*", RegexOption.MULTILINE), "■ ")
                        .trim()

                    // Append grounded web source titles if present
                    val chunks = cand0?.optJSONObject("groundingMetadata")?.optJSONArray("groundingChunks")
                    if (chunks != null && chunks.length() > 0) {
                        val titles = LinkedHashSet<String>()
                        for (i in 0 until chunks.length().coerceAtMost(3)) {
                            val wt = chunks.optJSONObject(i)?.optJSONObject("web")?.optString("title", "")?.trim() ?: ""
                            if (wt.isNotEmpty()) titles.add(wt)
                        }
                        if (titles.isNotEmpty()) {
                            cleaned += "\n\n[参照: ${titles.joinToString(" / ")}]"
                        }
                    }

                    if (cleaned.isNotEmpty()) {
                        return Pair(true, cleaned)
                    }
                } catch (e: Exception) {
                    lastErr = e.message ?: "JSON parse error"
                }
            } else if (respBody != null) {
                var errMsg = ""
                try {
                    errMsg = JSONObject(respBody).optJSONObject("error")?.optString("message", "") ?: ""
                } catch (_: Exception) {
                }
                if (errMsg.isNotEmpty()) lastErr = errMsg.take(140) else lastErr = "HTTP $code"
                if (code == 401 || code == 403) {
                    if (errMsg.lowercase(Locale.US).contains("api key") || errMsg.lowercase(Locale.US).contains("permission")) {
                        break // Invalid API key
                    }
                }
                // On 400 (tool unsupported) or 404 (model retired), continue to next discovered model!
                continue
            } else {
                lastErr = "通信タイムアウト (HTTP $code)"
            }
        }
        return Pair(false, lastErr)
    }

    private fun lookupWikipediaSummary(term: String): String {
        val cleanTerm = term.replace(Regex("《[^》]*》"), "").trim()
        for (lang in listOf("ja", "en")) {
            // 1. Direct REST page summary
            val directUrl = "https://$lang.wikipedia.org/api/rest_v1/page/summary/${Uri.encode(cleanTerm)}"
            val directJson = httpGetStr(directUrl, 32768, 6000)
            if (directJson != null) {
                try {
                    val obj = JSONObject(directJson)
                    val extract = obj.optString("extract", "").trim()
                    if (extract.isNotEmpty() && obj.optString("type") != "https://mediawiki.org/wiki/HyperSwitch/errors/not_found") {
                        val title = obj.optString("title", cleanTerm)
                        return "【$title】\n${extract.take(420)}"
                    }
                } catch (_: Exception) {
                }
            }
            // 2. Search API fallback for inflected / compound queries
            val searchUrl = "https://$lang.wikipedia.org/w/api.php?action=query&list=search&srsearch=${Uri.encode(cleanTerm)}&srlimit=1&format=json"
            val sJson = httpGetStr(searchUrl, 32768, 6000)
            if (sJson != null) {
                try {
                    val hit = JSONObject(sJson).optJSONObject("query")?.optJSONArray("search")?.optJSONObject(0)
                    val hitTitle = hit?.optString("title", "") ?: ""
                    if (hitTitle.isNotEmpty()) {
                        val sumJson = httpGetStr("https://$lang.wikipedia.org/api/rest_v1/page/summary/${Uri.encode(hitTitle)}", 32768, 6000)
                        if (sumJson != null) {
                            val extract = JSONObject(sumJson).optString("extract", "").trim()
                            if (extract.isNotEmpty()) {
                                return "【$hitTitle】\n${extract.take(420)}"
                            }
                        }
                    }
                } catch (_: Exception) {
                }
            }
        }
        return ""
    }

    // =========================================================================
    // XHTML / Encoding / Zip Path Helpers
    // =========================================================================

    private fun xhtmlToReaderText(html: String): String {
        var s = html
            .replace(Regex("<head[\\s\\S]*?</head>", RegexOption.IGNORE_CASE), "")
            .replace(Regex("<style[\\s\\S]*?</style>", RegexOption.IGNORE_CASE), "")
            .replace(Regex("<script[\\s\\S]*?</script>", RegexOption.IGNORE_CASE), "")
            .replace(Regex("<!--[\\s\\S]*?-->"), "")

        // Preserve Japanese <ruby> (both group ruby and multi-pair <rb>/<rt> mono-ruby) as `｜漢字《かんじ》`!
        s = s.replace(Regex("<ruby[^>]*>([\\s\\S]*?)</ruby>", RegexOption.IGNORE_CASE)) { m ->
            val inner = m.groupValues[1]
                .replace(Regex("<rp[^>]*>[\\s\\S]*?</rp>", RegexOption.IGNORE_CASE), "")
            val outPairs = StringBuilder()
            val curBase = StringBuilder()
            var inRt = false
            val curRt = StringBuilder()
            val tokRe = Regex("(<[^>]+>|[^<]+)")
            for (tm in tokRe.findAll(inner)) {
                val tok = tm.value
                if (tok.startsWith("<")) {
                    val low = tok.lowercase(Locale.US)
                    if (low.startsWith("<rt") && !low.endsWith("/>")) {
                        inRt = true
                        curRt.setLength(0)
                    } else if (low.startsWith("</rt")) {
                        inRt = false
                        val bClean = cleanInline(decodeHtmlEntities(curBase.toString()))
                        val rClean = cleanInline(decodeHtmlEntities(curRt.toString()))
                        if (bClean.isNotEmpty() && rClean.isNotEmpty()) {
                            outPairs.append("｜").append(bClean).append("《").append(rClean).append("》")
                        } else {
                            outPairs.append(bClean)
                        }
                        curBase.setLength(0)
                        curRt.setLength(0)
                    }
                } else {
                    if (inRt) curRt.append(tok) else curBase.append(tok)
                }
            }
            if (curBase.isNotEmpty()) {
                outPairs.append(cleanInline(decodeHtmlEntities(curBase.toString())))
            }
            outPairs.toString()
        }

        s = s.replace(Regex("<br\\s*/?>", RegexOption.IGNORE_CASE), "\n")
            .replace(Regex("</(?:p|div|li|tr|blockquote|section|article)>", RegexOption.IGNORE_CASE), "\n")
            .replace(Regex("<h[1-6][^>]*>([\\s\\S]*?)</h[1-6]>", RegexOption.IGNORE_CASE)) { m ->
                val ht = cleanInline(stripTags(m.groupValues[1]))
                if (ht.isNotEmpty()) "\n■ $ht\n" else "\n"
            }

        val plain = decodeHtmlEntities(s.replace(Regex("<[^>]+>"), ""))
        val lines = plain.replace("\r\n", "\n").replace('\r', '\n').split('\n')
        val out = StringBuilder()
        var blankRun = 0
        for (ln in lines) {
            val rtrimmed = ln.trimEnd()
            if (rtrimmed.isBlank()) {
                blankRun++
                if (blankRun <= 1 && out.isNotEmpty()) out.append('\n')
            } else {
                blankRun = 0
                out.append(rtrimmed.trimStart(' ', '\t')).append('\n')
            }
        }
        return out.toString().trim()
    }

    private fun decodeSmartText(bytes: ByteArray): String {
        if (bytes.isEmpty()) return ""
        // Strip UTF-8 BOM if present
        if (bytes.size >= 3 && bytes[0] == 0xEF.toByte() && bytes[1] == 0xBB.toByte() && bytes[2] == 0xBF.toByte()) {
            return String(bytes, 3, bytes.size - 3, Charsets.UTF_8)
        }
        // UTF-16 BOM check
        if (bytes.size >= 2 && bytes[0] == 0xFF.toByte() && bytes[1] == 0xFE.toByte()) {
            return String(bytes, Charsets.UTF_16LE)
        }
        if (bytes.size >= 2 && bytes[0] == 0xFE.toByte() && bytes[1] == 0xFF.toByte()) {
            return String(bytes, Charsets.UTF_16BE)
        }
        // Strict UTF-8 validation; if invalid byte sequences appear, decode as Shift_JIS (Windows-31J)!
        return try {
            val decoder = Charsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
            decoder.decode(ByteBuffer.wrap(bytes)).toString()
        } catch (_: CharacterCodingException) {
            try {
                String(bytes, Charset.forName("Windows-31J"))
            } catch (_: Exception) {
                String(bytes, Charset.forName("Shift_JIS"))
            }
        }
    }

    private fun normalizeZipPath(raw: String): String {
        val parts = ArrayList<String>()
        for (seg in raw.replace('\\', '/').split('/')) {
            if (seg.isEmpty() || seg == ".") continue
            if (seg == "..") {
                if (parts.isNotEmpty()) parts.removeAt(parts.size - 1)
            } else {
                parts.add(seg)
            }
        }
        return parts.joinToString("/")
    }

    private fun extractXmlAttr(tagAttrs: String, attrName: String): String {
        val m = Regex("\\b$attrName\\s*=\\s*[\"']([^\"']*)[\"']", RegexOption.IGNORE_CASE).find(tagAttrs)
        return m?.groupValues?.get(1)?.trim() ?: ""
    }

    private fun stripTags(s: String): String {
        return decodeHtmlEntities(s.replace(Regex("<[^>]+>"), ""))
    }

    private fun decodeHtmlEntities(s: String): String {
        var out = s
            .replace("&nbsp;", " ")
            .replace("&amp;", "&")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&quot;", "\"")
            .replace("&apos;", "'")
            .replace("&#39;", "'")
            .replace("&mdash;", "―")
            .replace("&hellip;", "…")
        out = Regex("&#x([0-9a-fA-F]+);").replace(out) { m ->
            val cp = m.groupValues[1].toIntOrNull(16)
            if (cp != null && cp in 1..0x10FFFF) String(Character.toChars(cp)) else ""
        }
        out = Regex("&#([0-9]+);").replace(out) { m ->
            val cp = m.groupValues[1].toIntOrNull(10)
            if (cp != null && cp in 1..0x10FFFF) String(Character.toChars(cp)) else ""
        }
        return out
    }

    private fun cleanInline(s: String): String {
        return s.replace(Regex("[\\r\\n\\t]+"), " ").replace(Regex("\\s{2,}"), " ").trim()
    }

    private fun sanitizeId(raw: String): String {
        return raw.replace(Regex("[^A-Za-z0-9_\\-]"), "").take(40)
    }

    private fun queryDisplayName(context: Context, uri: Uri): String {
        return try {
            context.contentResolver.query(uri, arrayOf(OpenableColumns.DISPLAY_NAME), null, null, null)?.use { c ->
                if (c.moveToFirst()) c.getString(0) ?: "" else ""
            } ?: (uri.lastPathSegment ?: "")
        } catch (_: Exception) {
            uri.lastPathSegment ?: ""
        }
    }

    private fun readBoundedBytes(ins: InputStream, maxBytes: Int): ByteArray {
        val bos = ByteArrayOutputStream(16384)
        val buf = ByteArray(8192)
        var total = 0
        while (total < maxBytes) {
            val n = ins.read(buf, 0, (maxBytes - total).coerceAtMost(buf.size))
            if (n < 0) break
            if (n > 0) {
                bos.write(buf, 0, n)
                total += n
            }
        }
        return bos.toByteArray()
    }

    private fun httpGetStr(urlStr: String, maxBytes: Int, timeoutMs: Int): String? {
        val conn = (URL(urlStr).openConnection() as HttpURLConnection).apply {
            instanceFollowRedirects = true
            requestMethod = "GET"
            connectTimeout = 5000
            readTimeout = timeoutMs
            setRequestProperty("Accept-Encoding", "gzip")
            setRequestProperty("Accept-Language", "ja-JP,ja;q=0.9")
            setRequestProperty("User-Agent", UA_BROWSER)
        }
        return try {
            if (conn.responseCode != 200) return null
            val raw = conn.inputStream ?: return null
            val enc = conn.contentEncoding?.lowercase(Locale.US) ?: ""
            val stream = if (enc.contains("gzip")) GZIPInputStream(raw) else raw
            stream.use { readBoundedBytes(it, maxBytes) }.toString(Charsets.UTF_8)
        } catch (_: Exception) {
            null
        } finally {
            conn.disconnect()
        }
    }

    private fun httpPostJson(urlStr: String, jsonBody: String, timeoutMs: Int): Pair<Int, String?> {
        val conn = (URL(urlStr).openConnection() as HttpURLConnection).apply {
            instanceFollowRedirects = true
            requestMethod = "POST"
            doOutput = true
            connectTimeout = 6000
            readTimeout = timeoutMs
            setRequestProperty("Content-Type", "application/json; charset=utf-8")
            setRequestProperty("Accept-Encoding", "gzip")
        }
        return try {
            val outBytes = jsonBody.toByteArray(Charsets.UTF_8)
            conn.setFixedLengthStreamingMode(outBytes.size)
            conn.outputStream.use { os ->
                os.write(outBytes)
                os.flush()
            }
            val code = conn.responseCode
            val raw = try {
                if (code >= 400) (conn.errorStream ?: conn.inputStream) else conn.inputStream
            } catch (_: Exception) {
                conn.errorStream
            }
            if (raw == null) return Pair(code, null)
            val enc = conn.contentEncoding?.lowercase(Locale.US) ?: ""
            val stream = if (enc.contains("gzip")) GZIPInputStream(raw) else raw
            val txt = stream.use { readBoundedBytes(it, 131072) }.toString(Charsets.UTF_8)
            Pair(code, txt)
        } catch (_: Exception) {
            Pair(0, null)
        } finally {
            conn.disconnect()
        }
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
