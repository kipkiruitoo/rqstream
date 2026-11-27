package com.rqbit.streamserver

/**
 * JNI entry points of libstream_server.so.
 *
 * The package and class name are part of the native library's ABI (the
 * exported symbols are `Java_com_rqbit_streamserver_StreamServer_*`), so they
 * can't move without rebuilding the library with new names.
 */
object StreamServer {
    init {
        System.loadLibrary("stream_server")
    }

    /**
     * Give the native TLS verifier the app's Context. Must run once before
     * [start]: the server's HTTPS requests (trackers, .torrent downloads)
     * abort the process otherwise.
     */
    @JvmStatic
    external fun initTls(context: android.content.Context)

    /**
     * Start the HTTP server on 127.0.0.1:[port], keeping torrent data in
     * [downloadDir]. Blocks until the listener is bound. Calling it while
     * the server runs does nothing and returns true.
     */
    @JvmStatic
    external fun start(downloadDir: String, port: Int): Boolean

    /** Stop the server and release its resources. */
    @JvmStatic
    external fun stop()
}
