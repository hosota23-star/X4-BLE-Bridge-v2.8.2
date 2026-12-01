package com.x4tether.bridge

import android.Manifest
import android.app.Activity
import android.app.AlertDialog
import android.content.BroadcastReceiver
import android.content.Context
import android.content.Intent
import android.content.IntentFilter
import android.content.pm.PackageManager
import android.graphics.Typeface
import android.net.Uri
import android.os.Build
import android.os.Bundle
import android.provider.Settings
import android.text.InputType
import android.view.ViewGroup
import android.widget.Button
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import android.widget.Toast
import java.util.concurrent.Executors

class MainActivity : Activity() {

    companion object {
        private const val REQ_IMPORT_BOOK = 201
    }

    private lateinit var statusView: TextView
    private lateinit var logView: TextView
    private val testExecutor = Executors.newSingleThreadExecutor()

    private val logReceiver = object : BroadcastReceiver() {
        override fun onReceive(context: Context?, intent: Intent?) {
            refreshUi()
        }
    }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        LineMessageHub.init(applicationContext)
        ReaderBookHub.init(applicationContext)

        val pad = (16 * resources.displayMetrics.density).toInt()
        val root = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(pad, pad, pad, pad)
        }

        val title = TextView(this).apply {
            text = "X4 BLE Bridge v2.8.0"
            textSize = 22f
            setTypeface(null, Typeface.BOLD)
        }
        root.addView(title)

        val subtitle = TextView(this).apply {
            text = "BLE Proxy + Stock + Transit + LINE/Gmail + AI Reader"
            textSize = 13f
            setPadding(0, 4, 0, pad / 2)
        }
        root.addView(subtitle)

        statusView = TextView(this).apply {
            textSize = 13f
            setPadding(0, 4, 0, pad / 2)
        }
        root.addView(statusView)

        val svcRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
        }
        val lpHalf = LinearLayout.LayoutParams(0, ViewGroup.LayoutParams.WRAP_CONTENT, 1f)
        val btnStart = Button(this).apply {
            text = "Start BLE Bridge"
            layoutParams = lpHalf
            setOnClickListener {
                if (ensurePermissions()) {
                    startForegroundService(Intent(this@MainActivity, TetherBleService::class.java))
                    statusView.postDelayed({ refreshUi() }, 300)
                }
            }
        }
        val btnStop = Button(this).apply {
            text = "Stop BLE"
            layoutParams = lpHalf
            setOnClickListener {
                TetherBleService.setDesiredEnabled(this@MainActivity, false)
                stopService(Intent(this@MainActivity, TetherBleService::class.java))
                statusView.postDelayed({ refreshUi() }, 200)
            }
        }
        svcRow.addView(btnStart)
        svcRow.addView(btnStop)
        root.addView(svcRow)

        // InkReader: Import EPUB/TXT + Set Gemini API Key
        val readerRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
        }
        val btnImportBook = Button(this).apply {
            text = "Import EPUB/TXT Book"
            layoutParams = lpHalf
            setOnClickListener {
                val intent = Intent(Intent.ACTION_OPEN_DOCUMENT).apply {
                    addCategory(Intent.CATEGORY_OPENABLE)
                    type = "*/*"
                    putExtra(Intent.EXTRA_MIME_TYPES, arrayOf("application/epub+zip", "text/plain", "application/octet-stream"))
                }
                startActivityForResult(intent, REQ_IMPORT_BOOK)
            }
        }
        val btnGeminiKey = Button(this).apply {
            text = "Set Gemini API Key"
            layoutParams = lpHalf
            setOnClickListener {
                promptGeminiApiKey()
            }
        }
        readerRow.addView(btnImportBook)
        readerRow.addView(btnGeminiKey)
        root.addView(readerRow)

        val btnNotifAccess = Button(this).apply {
            text = "Enable LINE Notification Access (for InkInbox)"
            setOnClickListener {
                try {
                    startActivity(Intent(Settings.ACTION_NOTIFICATION_LISTENER_SETTINGS))
                } catch (_: Exception) {
                }
            }
        }
        root.addView(btnNotifAccess)

        val btnTestProxy = Button(this).apply {
            text = "Self-Test Mobile HTTP + Zlib Engine"
            setOnClickListener {
                TetherBleService.appendLog(this@MainActivity, "Self-test: fetching Open-Meteo...")
                testExecutor.execute {
                    val sampleReq = """{"u":"https://api.open-meteo.com/v1/forecast?latitude=35.44&longitude=139.64&current=temperature_2m","m":"GET","z":1}"""
                    val res = HttpProxyEngine.executeJsonRequest(sampleReq)
                    runOnUiThread {
                        if (res.isError) {
                            TetherBleService.appendLog(
                                this@MainActivity,
                                "Self-test ERR: ${res.payload.toString(Charsets.UTF_8)}"
                            )
                        } else {
                            TetherBleService.appendLog(
                                this@MainActivity,
                                "Self-test OK: HTTP ${res.httpStatus} (${res.rawLength}B -> ${res.payload.size}B, zlib=${res.isZlib})"
                            )
                        }
                        refreshUi()
                    }
                }
            }
        }
        root.addView(btnTestProxy)

        val testRow = LinearLayout(this).apply {
            orientation = LinearLayout.HORIZONTAL
            setPadding(0, pad / 4, 0, pad / 4)
        }
        val btnTestOn = Button(this).apply {
            text = "Hotspot ON"
            layoutParams = lpHalf
            setOnClickListener {
                TetherBleService.fireMacroDroidIntent(this@MainActivity, BleConstants.ACTION_TETHER_ON)
                refreshUi()
            }
        }
        val btnTestOff = Button(this).apply {
            text = "Hotspot OFF"
            layoutParams = lpHalf
            setOnClickListener {
                TetherBleService.fireMacroDroidIntent(this@MainActivity, BleConstants.ACTION_TETHER_OFF)
                refreshUi()
            }
        }
        testRow.addView(btnTestOn)
        testRow.addView(btnTestOff)
        root.addView(testRow)

        val btnBattery = Button(this).apply {
            text = "Open App Info (Battery Unrestricted / Allow Restricted Settings)"
            setOnClickListener {
                val i = Intent(Settings.ACTION_APPLICATION_DETAILS_SETTINGS).apply {
                    data = Uri.fromParts("package", packageName, null)
                }
                startActivity(i)
            }
        }
        root.addView(btnBattery)

        val logHeader = TextView(this).apply {
            text = "\nBLE & Proxy Event Log:"
            textSize = 14f
            setTypeface(null, Typeface.BOLD)
        }
        root.addView(logHeader)

        logView = TextView(this).apply {
            textSize = 12f
            typeface = Typeface.MONOSPACE
        }
        val scroll = ScrollView(this).apply {
            layoutParams = LinearLayout.LayoutParams(
                ViewGroup.LayoutParams.MATCH_PARENT,
                ViewGroup.LayoutParams.MATCH_PARENT
            )
            addView(logView)
        }
        root.addView(scroll)

        setContentView(root)
        if (ensurePermissions() && TetherBleService.isDesiredEnabled(this) && !TetherBleService.isRunning) {
            startForegroundService(Intent(this, TetherBleService::class.java))
        }
    }

    private fun promptGeminiApiKey() {
        val current = ReaderBookHub.getGeminiApiKey(this)
        val input = EditText(this).apply {
            hint = "AIza... (Google AI Studio API Key)"
            setText(current)
            inputType = InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_VISIBLE_PASSWORD
        }
        AlertDialog.Builder(this)
            .setTitle("Gemini API Key (InkReader)")
            .setMessage("Google AI Studio の API キーを貼り付けてください（空欄保存で Wikipedia 辞書モードに戻ります）")
            .setView(input)
            .setPositiveButton("保存") { _, _ ->
                val k = input.text?.toString()?.trim() ?: ""
                ReaderBookHub.setGeminiApiKey(this, k)
                Toast.makeText(this, if (k.isNotEmpty()) "Gemini APIキーを保存しました" else "APIキーを消去しました", Toast.LENGTH_SHORT).show()
                refreshUi()
            }
            .setNegativeButton("キャンセル", null)
            .show()
    }

    @Deprecated("Deprecated in Java")
    override fun onActivityResult(requestCode: Int, resultCode: Int, data: Intent?) {
        super.onActivityResult(requestCode, resultCode, data)
        if (requestCode == REQ_IMPORT_BOOK && resultCode == RESULT_OK) {
            val uri = data?.data ?: return
            TetherBleService.appendLog(this, "Importing book from file picker...")
            refreshUi()
            testExecutor.execute {
                try {
                    val meta = ReaderBookHub.importBookFromUri(this, uri)
                    runOnUiThread {
                        Toast.makeText(
                            this,
                            "『${meta.title}』を取り込みました (${meta.chunkCount}分割)",
                            Toast.LENGTH_LONG
                        ).show()
                        refreshUi()
                    }
                } catch (e: Exception) {
                    runOnUiThread {
                        TetherBleService.appendLog(this, "Book import failed: ${e.message}")
                        Toast.makeText(this, "取込エラー: ${e.message}", Toast.LENGTH_LONG).show()
                        refreshUi()
                    }
                }
            }
        }
    }

    override fun onResume() {
        super.onResume()
        val filter = IntentFilter(BleConstants.ACTION_LOG_UPDATED)
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            registerReceiver(logReceiver, filter, RECEIVER_NOT_EXPORTED)
        } else {
            registerReceiver(logReceiver, filter)
        }
        refreshUi()
    }

    override fun onPause() {
        try {
            unregisterReceiver(logReceiver)
        } catch (_: Exception) {
        }
        super.onPause()
    }

    private fun refreshUi() {
        val state = if (TetherBleService.isRunning) TetherBleService.statusText else "Stopped"
        val reqs = TetherBleService.proxyRequestsCount.get()
        val rawKb = TetherBleService.rawBytesTotal.get() / 1024.0
        val bleKb = TetherBleService.bleBytesTotal.get() / 1024.0
        val linePerm = if (LineMessageHub.isNotificationAccessGranted(this)) "OK" else "OFF"
        val gemStatus = if (ReaderBookHub.getGeminiApiKey(this).isNotEmpty()) "SET" else "Unset(Wiki)"
        val bookCnt = ReaderBookHub.getBookCount(this)
        statusView.text = String.format(
            java.util.Locale.US,
            "Status: %s\nLINE: %s  |  Reader Books: %d  |  Gemini Key: %s\nProxied: %d reqs (HTTP %.1f KB -> BLE %.1f KB)",
            state, linePerm, bookCnt, gemStatus, reqs, rawKb, bleKb
        )
        logView.text = TetherBleService.logs.reversed().joinToString("\n")
    }

    private fun ensurePermissions(): Boolean {
        val needed = mutableListOf<String>()
        if (checkSelfPermission(Manifest.permission.BLUETOOTH_ADVERTISE) != PackageManager.PERMISSION_GRANTED) {
            needed.add(Manifest.permission.BLUETOOTH_ADVERTISE)
        }
        if (checkSelfPermission(Manifest.permission.BLUETOOTH_CONNECT) != PackageManager.PERMISSION_GRANTED) {
            needed.add(Manifest.permission.BLUETOOTH_CONNECT)
        }
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU &&
            checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED
        ) {
            needed.add(Manifest.permission.POST_NOTIFICATIONS)
        }
        if (needed.isNotEmpty()) {
            requestPermissions(needed.toTypedArray(), 100)
            return false
        }
        return true
    }

    override fun onRequestPermissionsResult(requestCode: Int, permissions: Array<out String>, grantResults: IntArray) {
        super.onRequestPermissionsResult(requestCode, permissions, grantResults)
        refreshUi()
    }
}
