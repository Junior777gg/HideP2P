import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.SocketException
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random

class SafeChannel(
    override val tempDir: String,
    override val manager: P2PManager,
    override val socket: DatagramSocket,
    override val inetSocketAddress: InetSocketAddress,
    override val crypto: LocalCrypto,
    override val peer: PeerCrypto,
) : PrivateP2PChannel{
    private val rawPackets = Channel<ByteArray>(Channel.UNLIMITED)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val sendGroups = Owner(mutableMapOf<Int, SendGroup>())
    private val receiveGroups = Owner(mutableMapOf<Int, ReceiveGroup>())
    override val receive = Channel<Array<Message>>(Channel.UNLIMITED)
    private val router = Router()
    override var status = ""

    internal inner class Router {
        internal val packets = Channel<Packet>(Channel.UNLIMITED)

        init {
            scope.launch {
                for (packet in packets) {
                    try {
                        if (packet.packetType == LOST_PACKETS || packet.packetType == ACK || packet.packetType == GET_NEW) {
                            sendGroups.execute {
                                this[packet.id]?.mailbox?.trySend(packet)
                            }
                        } else if(packet.packetType == REQUEST_ACK && !receiveGroups.execute { containsKey(packet.id) }) {
                            rawSend(createACK(packet.id, packet.counter))
                        }else {
                            val receiveGroup =
                                if (receiveGroups.execute { containsKey(packet.id) }) {
                                    receiveGroups.execute { this[packet.id]!! }
                                } else {
                                    receiveGroups.execute {
                                        this[packet.id] = ReceiveGroup(
                                            tempDir,
                                            manager.sendLost,
                                            packet.arraySize,
                                            packet.id
                                        ) { rawSend(it) }
                                        this[packet.id]!!.also { group ->
                                            group.start(scope) {
                                                scope.launch {
                                                    receive.trySend(it)
                                                    receiveGroups.execute {
                                                        remove(group.id)
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            receiveGroup.mailbox.trySend(packet)
                        }
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        e.printStackTrace()
                    }
                }
            }
        }
    }

    init {
        scope.launch {
            launch {
                receivePacket()
            }
            launch {
                receiveRaw()
            }

        }
    }

    override suspend fun send(vararg data: Any) {
        val sendGroup = sendGroups.execute {
            var id = Random.nextInt()
            while (containsKey(id)) {
                id = Random.nextInt()
            }
            SendGroup(id, data) { rawSend(it) }.also {
                this[id] = it
            }
        }
        sendGroup.start(scope) {
            scope.launch {
                sendGroups.execute {
                    remove(sendGroup.id)
                }
            }
        }
    }

    private fun receiveRaw() {
        while (true) {
            try {
                val buffer = ByteArray(1200)
                val datagramPacket = DatagramPacket(buffer, buffer.size)
                socket.receive(datagramPacket)
                status = "first"
                if (datagramPacket.length == 0) continue
                rawPackets.trySend(buffer.copyOfRange(0, datagramPacket.length))
            } catch (e: CancellationException) {
                throw e
            } catch (_: SocketException) {
                break
            } catch (e: Exception) {
                Logger.logger.log {
                    e.printStackTrace()
                }
                continue
            }
        }
    }

    private suspend fun receivePacket() {
        for (buffer in rawPackets) {
            val plain = try {
                crypto.decrypt(buffer)
            } catch (_: Exception) {
                continue
            }
            if (plain.size < 40) continue
            val packet = decodeHeader(plain)
            if (packet.packetType == FORK) {
                manager.forkInfo[manager.forkId] = packet.data.decodeToString()
                continue
            }
            if (packet.packetType == DISCONNECT) {
                CoroutineScope(Dispatchers.Default).launch {
                    manager.breakConnection(false)
                }
                continue
            }
            router.packets.trySend(packet)
        }
    }

    override fun closeChannel() {
        sendGroups.close()
        receiveGroups.close()
        router.packets.close()
        socket.close()
        scope.cancel()
    }
}