package com.hyperion.grabber.common.network

import com.hyperion.grabber.common.HyperionScreenService.HyperionThreadBroadcaster
import java.io.IOException
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference

class HyperionThread(
    private val callback: HyperionThreadBroadcaster,
    private val host: String?,
    private val port: Int,
    private val priority: Int,
    reconnect: Boolean,
    delaySeconds: Int
) : Thread(TAG) {

    private val reconnectDelayMs = (delaySeconds * 1000).toLong()
    private val reconnectEnabled = AtomicBoolean(reconnect)
    private val connected = AtomicBoolean(false)
    private val clientRef = AtomicReference<HyperionClient>()
    private val networkExecutor: ExecutorService = Executors.newSingleThreadExecutor()
    
    private val latestFrame = AtomicReference<FrameData>()
    private var lastFrameNumber = 0L
    private var sendTaskScheduled = AtomicBoolean(false)
    private val paused = AtomicBoolean(false)

    val receiver: HyperionThreadListener = object : HyperionThreadListener {
        override fun sendFrame(data: ByteArray, width: Int, height: Int) {
            val client = clientRef.get()
            if (paused.get() || client == null || !client.isConnected()) return

            ++lastFrameNumber
            latestFrame.set(FrameData(data, width, height, lastFrameNumber))
            
            if (sendTaskScheduled.compareAndSet(false, true)) {
                networkExecutor.submit { sendLatestFrame() }
            }
        }

        private fun sendLatestFrame() {
            try {
                val frame = latestFrame.getAndSet(null) ?: return
                val client = clientRef.get()

                if (client != null && client.isConnected()) {
                    client.setImage(frame.data, frame.width, frame.height, priority, FRAME_DURATION)

                    if (client is HyperionFlatBuffers) {
                        client.cleanReplies()
                    }
                }
            } catch (e: IOException) {
                handleError(e)
            } finally {
                sendTaskScheduled.set(false)
            }
        }

        override fun clear() {
            val client = clientRef.get()
            if (client != null && client.isConnected()) {
                try {
                    client.clear(priority)
                } catch (e: IOException) {
                    callback.onConnectionError(e.hashCode(), e.message ?: "Unknown error")
                }
            }
        }

        override fun disconnect() {
            latestFrame.set(null)
            lastFrameNumber = 0
            sendTaskScheduled.set(false)

            if (!networkExecutor.isShutdown) {
                networkExecutor.shutdownNow()
                try {
                    networkExecutor.awaitTermination(SHUTDOWN_TIMEOUT_MS.toLong(), TimeUnit.MILLISECONDS)
                } catch (e: InterruptedException) {
                    currentThread().interrupt()
                }
            }

            val client = clientRef.getAndSet(null)
            if (client != null) {
                try {
                    client.disconnect()
                } catch (ignored: IOException) {
                }
            }

            connected.set(false)
        }

        override fun sendStatus(isGrabbing: Boolean) {
            callback.onReceiveStatus(isGrabbing)
        }
    }

    override fun run() {
        connect()
    }

    fun pauseConnection() {
        paused.set(true)
        latestFrame.set(null)
        lastFrameNumber = 0
        sendTaskScheduled.set(false)

        // Send clear(priority) and drop the socket, serialized on the network executor
        // so the clear goes out before the socket closes (Hyperion then falls back to
        // lower priorities / LEDs off). The old TCP connection is dead after sleep/wake
        // while Socket.isConnected() still reports true, so it must not be reused.
        if (!networkExecutor.isShutdown) {
            networkExecutor.submit {
                val client = clientRef.getAndSet(null)
                if (client != null) {
                    try {
                        if (client.isConnected()) client.clear(priority)
                    } catch (ignored: IOException) {
                    }
                    try {
                        client.disconnect()
                    } catch (ignored: IOException) {
                    }
                }
                connected.set(false)
            }
        } else {
            val client = clientRef.getAndSet(null)
            if (client != null) {
                try {
                    client.disconnect()
                } catch (ignored: IOException) {
                }
            }
            connected.set(false)
        }

        // Stop the connect() retry loop so it can't create a duplicate client while paused.
        if (isAlive) {
            interrupt()
        }
    }

    fun resumeConnection() {
        if (networkExecutor.isShutdown) return
        paused.set(false)
        networkExecutor.submit {
            if (clientRef.get() != null && connected.get()) {
                return@submit
            }
            connectWithRetry()
        }
    }

    private fun tryConnectOnce(): Boolean {
        try {
            val client = createClient()
            if (client.isConnected()) {
                clientRef.set(client)
                connected.set(true)
                callback.onConnected()
                return true
            }
            callback.onConnectionError(0, "Failed to reconnect")
        } catch (e: IOException) {
            callback.onConnectionError(e.hashCode(), e.message ?: "Unknown error")
        }
        return false
    }

    /**
     * Keeps retrying until connected again or the screen goes to sleep.
     * Wi-Fi can take longer than one reconnect delay to come back after wake,
     * so a single retry leaves the grabber permanently disconnected.
     */
    private fun connectWithRetry() {
        if (tryConnectOnce()) return
        if (!reconnectEnabled.get()) return
        while (!paused.get()) {
            sleepSafe(reconnectDelayMs)
            if (paused.get()) return
            if (tryConnectOnce()) return
        }
    }

    private fun createClient(): HyperionClient {
        return HyperionFlatBuffers(host, port, priority)
    }

    private fun connect() {
        // Always attempt the initial connection; only retry when reconnect is enabled.
        do {
            try {
                val client = createClient()
                if (client.isConnected()) {
                    clientRef.set(client)
                    connected.set(true)
                    callback.onConnected()
                    return
                }
            } catch (e: IOException) {
                callback.onConnectionError(e.hashCode(), e.message ?: "Unknown error")
            }
            if (!reconnectEnabled.get() || isInterrupted || paused.get()) return
            sleepSafe(reconnectDelayMs)
        } while (true)
    }

    private fun handleError(e: IOException) {
        callback.onConnectionError(e.hashCode(), e.message ?: "Unknown error")

        if (!reconnectEnabled.get() || paused.get()) return

        // Drop the dead client immediately so frames stop being written to a
        // broken socket (which would otherwise loop "Broken pipe" forever).
        val deadClient = clientRef.getAndSet(null)
        if (deadClient != null) {
            try {
                deadClient.disconnect()
            } catch (ignored: IOException) {
            }
        }
        connected.set(false)
        connectWithRetry()
    }

    private fun sleepSafe(ms: Long) {
        try {
            sleep(ms)
        } catch (e: InterruptedException) {
            currentThread().interrupt()
        }
    }

    private class FrameData(val data: ByteArray, val width: Int, val height: Int, val frameNumber: Long)

    interface HyperionThreadListener {
        fun sendFrame(data: ByteArray, width: Int, height: Int)
        fun clear()
        fun disconnect()
        fun sendStatus(isGrabbing: Boolean)
    }

    companion object {
        private const val TAG = "HyperionThread"
        private const val FRAME_DURATION = -1
        private const val SHUTDOWN_TIMEOUT_MS = 100
    }
}
