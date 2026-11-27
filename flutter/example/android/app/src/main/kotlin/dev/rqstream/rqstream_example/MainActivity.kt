package dev.rqstream.rqstream_example

import android.content.ActivityNotFoundException
import android.content.Intent
import android.net.Uri
import io.flutter.embedding.android.FlutterActivity
import io.flutter.embedding.engine.FlutterEngine
import io.flutter.plugin.common.MethodChannel

class MainActivity : FlutterActivity() {
    override fun configureFlutterEngine(flutterEngine: FlutterEngine) {
        super.configureFlutterEngine(flutterEngine)
        MethodChannel(flutterEngine.dartExecutor.binaryMessenger, "rqstream_example/player")
            .setMethodCallHandler { call, result ->
                if (call.method != "open") return@setMethodCallHandler result.notImplemented()
                val url = call.argument<String>("url")
                    ?: return@setMethodCallHandler result.error("NO_URL", "url required", null)
                // video/* so the chooser offers video players, not the browser.
                val view = Intent(Intent.ACTION_VIEW).setDataAndType(Uri.parse(url), "video/*")
                try {
                    startActivity(Intent.createChooser(view, "Open with"))
                    result.success(true)
                } catch (e: ActivityNotFoundException) {
                    result.success(false)
                }
            }
    }
}
