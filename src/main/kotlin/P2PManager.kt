import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import java.net.DatagramSocket
import java.net.InetAddress
import java.net.InetSocketAddress
import kotlin.time.Duration.Companion.seconds

data class ICECandidates(
    val ipv4: InetSocketAddress?,
    val localIpv4: InetSocketAddress?,
    val ipv6: InetSocketAddress?,
    val localIpv6: InetSocketAddress?,
    val publicKey: String
)

interface Log {
    fun log(lambda: () -> Unit)
}

object Logger {
    lateinit var logger: Log
}

class P2PManager(val tempDir: String, val sendLost: Boolean, val onEnd: () -> Unit) {
    internal val forkInfo = mutableMapOf<Int, String>()
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    @Volatile
    internal var forkId = 0

    internal val crypto = LocalCrypto()

    companion object {
        fun getICEFromString(iceCandidates: String): ICECandidates {
            val split = iceCandidates.split("&")
            return ICECandidates(
                if (split[0] == "null" || split[1] == "null") {
                    null
                } else {
                    InetSocketAddress(InetAddress.getByName(split[0]), split[1].toInt())
                },
                if (split[2] == "null" || split[3] == "null") {
                    null
                } else {
                    InetSocketAddress(InetAddress.getByName(split[2]), split[3].toInt())
                },
                if (split[4] == "null" || split[5] == "null") {
                    null
                } else {
                    InetSocketAddress(InetAddress.getByName(split[4]), split[5].toInt())
                },
                if (split[6] == "null" || split[7] == "null") {
                    null
                } else {
                    InetSocketAddress(InetAddress.getByName(split[6]), split[7].toInt())
                },
                publicKey = split[8]
            )
        }
    }

    fun fork(sendLost: Boolean, onEnd: () -> Unit): Flow<P2PManager?> {
        return flow {
            try {
                val manager = P2PManager(tempDir, sendLost, onEnd)
                channel!!.sendFork(manager.getICECandidates().encodeToByteArray())
                while (forkInfo[forkId] == null) {
                    delay(300)
                }
                val info = forkInfo[forkId]!!
                forkId++
                manager.createConnection(getICEFromString(info))
                Logger.logger.log { println("fork successfully created") }
                emit(manager)
            } catch (e: Exception) {
                Logger.logger.log { println(e.message ?: "fork failed") }
                emit(null)
            }
        }
    }

    private val myIpv4LocalAddress = StunManager.getLocalAddress(false)
    private val myIpv6LocalAddress = StunManager.getLocalAddress(true)
    private val socketIpv4 = try {
        DatagramSocket(myIpv4LocalAddress)
    } catch (_: Exception) {
        null
    }
    private val socketIpv6 = try {
        DatagramSocket(myIpv6LocalAddress)
    } catch (_: Exception) {
        null
    }
    private val myIpv4Address: InetSocketAddress? by lazy {
        if (socketIpv4 != null) StunManager.getAddress(socketIpv4, false) else null
    }
    private val myIpv6Address: InetSocketAddress? by lazy {
        if (socketIpv6 != null) StunManager.getAddress(socketIpv6, true) else null
    }

    var channel: P2PChannel? = null

    @Volatile
    internal var status = ""

    fun getICECandidates(): String {
        return buildString {
            append(myIpv4Address?.hostString ?: "null", "&")
            append(myIpv4Address?.port ?: "null", "&")
            append(myIpv4LocalAddress?.hostString ?: "null", "&")
            append(myIpv4LocalAddress?.port ?: "null", "&")
            append(myIpv6Address?.hostString ?: "null", "&")
            append(myIpv6Address?.port ?: "null", "&")
            append(myIpv6LocalAddress?.hostString ?: "null", "&")
            append(myIpv6LocalAddress?.port ?: "null", "&")
            append(crypto.publicBytes.toHexString())
        }
    }

    suspend fun createConnection(iceCandidates: ICECandidates): P2PChannel {
        socketIpv4?.soTimeout = 0
        socketIpv6?.soTimeout = 0
        scope.launch {
            val peer = PeerCrypto(iceCandidates.publicKey.hexToByteArray())
            try {
                when {
                    iceCandidates.ipv6 != null && myIpv6Address != null -> {
                        if (iceCandidates.ipv6.hostString != myIpv6Address!!.hostString) {
                            channel =
                                P2PChannel(tempDir, socketIpv6!!, iceCandidates.ipv6, this@P2PManager, crypto, peer)
                        } else {
                            channel = P2PChannel(
                                tempDir,
                                socketIpv6!!,
                                iceCandidates.localIpv6!!,
                                this@P2PManager,
                                crypto,
                                peer
                            )
                        }
                        socketIpv4!!.close()
                    }

                    iceCandidates.ipv4 != null && myIpv4Address != null -> {
                        if (iceCandidates.ipv4.hostString != myIpv4Address!!.hostString) {
                            channel = P2PChannel(
                                tempDir,
                                socketIpv4!!,
                                iceCandidates.ipv4,
                                this@P2PManager,
                                crypto,
                                peer
                            )
                        } else {
                            channel = P2PChannel(
                                tempDir,
                                socketIpv4!!,
                                iceCandidates.localIpv4!!,
                                this@P2PManager,
                                crypto,
                                peer
                            )
                        }
                        socketIpv6!!.close()
                    }
                }
            } catch (e: Exception) {
                Logger.logger.log { println(e.message ?: "Connection failed") }
            }
            launch {
                while (true) {
                    try {
                        if (status == "") {
                            channel!!.rawSend(byteArrayOf())
                        } else {
                            for (i in 0 until 5) {
                                channel!!.rawSend(byteArrayOf())
                                delay(100)
                            }
                            break
                        }
                        delay(1000)
                    } catch (e: Exception) {
                        Logger.logger.log { println(e.message ?: "Connection failed") }
                    }
                }
            }
            launch {
                while (status == "") {
                    status = channel!!.status
                    delay(250)
                }
                Logger.logger.log { println(status) }
            }
        }

        while (true) {
            if (status != "") {
                keepConnection()
                return channel!!
            }
            delay(100)
        }
    }

    internal fun keepConnection() {
        scope.launch {
            while (true) {
                if (this.isActive) {
                    channel!!.rawSend(byteArrayOf())
                    delay(10.seconds)
                }
            }
        }
    }

    fun breakConnection(sendDisconnect: Boolean = true) {
        if (sendDisconnect) {
            channel!!.senDisconnect()
        }
        scope.cancel()
        channel!!.closeChannel()
        onEnd()
    }
}