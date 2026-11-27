package dev.rqstream

import android.content.Context
import android.os.Handler
import android.os.Looper
import com.rqbit.streamserver.StreamServer
import io.flutter.embedding.engine.plugins.FlutterPlugin
import io.flutter.plugin.common.MethodCall
import io.flutter.plugin.common.MethodChannel
import java.io.File
import java.util.concurrent.Executors

/**
 * Starts and stops the native server. Android needs this rather than dart:ffi
 * alone because the server's TLS verifier must be handed a Context first.
 * Everything else goes over the server's HTTP API, from Dart.
 */
class RqstreamPlugin : FlutterPlugin, MethodChannel.MethodCallHandler {
    private lateinit var channel: MethodChannel
    private lateinit var context: Context

    // start() blocks until the listener is bound; keep it off the main thread.
    private val worker = Executors.newSingleThreadExecutor()
    private val main = Handler(Looper.getMainLooper())

    override fun onAttachedToEngine(binding: FlutterPlugin.FlutterPluginBinding) {
        context = binding.applicationContext
        channel = MethodChannel(binding.binaryMessenger, "dev.rqstream/server")
        channel.setMethodCallHandler(this)
    }

    override fun onDetachedFromEngine(binding: FlutterPlugin.FlutterPluginBinding) {
        channel.setMethodCallHandler(null)
    }

    override fun onMethodCall(call: MethodCall, result: MethodChannel.Result) {
        when (call.method) {
            "defaultDownloadDir" -> result.success(defaultDownloadDir())
            "start" -> {
                val dir = call.argument<String>("downloadDir") ?: defaultDownloadDir()
                val port = call.argument<Int>("port") ?: 11470
                worker.execute {
                    val outcome = runCatching {
                        File(dir).mkdirs()
                        initTlsOnce(context)
                        StreamServer.start(dir, port)
                    }
                    main.post {
                        outcome.fold(
                            onSuccess = { result.success(it) },
                            onFailure = { result.error("START_FAILED", it.message, null) },
                        )
                    }
                }
            }
            "stop" -> worker.execute {
                val outcome = runCatching { StreamServer.stop() }
                main.post {
                    outcome.fold(
                        onSuccess = { result.success(null) },
                        onFailure = { result.error("STOP_FAILED", it.message, null) },
                    )
                }
            }
            else -> result.notImplemented()
        }
    }

    private fun defaultDownloadDir(): String = File(context.filesDir, "rqstream").absolutePath

    private companion object {
        @Volatile
        private var tlsReady = false

        @Synchronized
        fun initTlsOnce(context: Context) {
            if (tlsReady) return
            StreamServer.initTls(context)
            tlsReady = true
        }
    }
}
