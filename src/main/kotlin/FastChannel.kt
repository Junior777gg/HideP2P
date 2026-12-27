import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.io.ByteArrayInputStream
import java.io.File
import java.io.RandomAccessFile
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress
import java.net.SocketException
import java.util.BitSet
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

class FastChannel(
    override val tempDir: String,
    override val manager: P2PManager,
    override val socket: DatagramSocket,
    override val inetSocketAddress: InetSocketAddress,
    override val crypto: LocalCrypto,
    override val peer: PeerCrypto,
) : PrivateP2PChannel {
    override val receive = Channel<Array<Message>>(Channel.UNLIMITED)
    private val rawPackets = Channel<ByteArray>(Channel.UNLIMITED)
    override var status: String = ""
    private val map = ConcurrentHashMap<Int, Channel<Packet>>()
    val scope = CoroutineScope(Dispatchers.IO)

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
        data.forEach {
            transfer(it)
        }
    }

    private fun transfer(any: Any) {
        val buffer = ByteArray(maxBytesInPacket)
        val id = Random.nextInt()
        val stream = when (any) {
            is ByteArray -> {
                buffer[24] = 0
                ByteArrayInputStream(any)
            }

            is String -> {
                buffer[24] = 1
                ByteArrayInputStream(any.encodeToByteArray())
            }

            is File -> {
                buffer[24] = 2
                any.inputStream()
            }

            else -> return
        }
        try {
            val dataSize = stream.available()
            val packetCount = (dataSize + maxDataBytes - 1) / maxDataBytes
            for (number in 0 until packetCount) {
                val size = minOf(maxDataBytes, (dataSize - maxDataBytes * number))
                buffer.putInt(number, 0)
                buffer.putInt(id, 8)
                buffer.putInt(packetCount, 12)
                buffer.putInt(0, 16)
                buffer.putInt(0, 20)
                buffer[25] = DATA.toByte()
                stream.readNBytes(buffer, headerSize, size)
                rawSend(buffer.copyOfRange(0, size + headerSize))
            }
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
        } finally {
            stream.close()
        }
    }

    private suspend fun merger(firstPacket: Packet) = withContext(Dispatchers.IO) {
        val file = File(tempDir, Random.nextLong().toString() + Random.nextLong().toString()).apply {
            createNewFile()
        }
        val bitset = BitSet(firstPacket.packetCount)
        val raf = RandomAccessFile(file, "rw")
        try {
            val channel = map[firstPacket.id]!!
            while (bitset.cardinality() < firstPacket.packetCount) {
                val packet = withTimeout(2.seconds) {
                    channel.receive()
                }
                val data = packet.data
                raf.seek(packet.number * 1000L)
                raf.write(data)
                bitset.set(packet.number)
            }
            raf.close()
            when (firstPacket.className) {
                "ByteArray" -> {
                    val bytes = file.readBytes()
                    receive.send(arrayOf(Bytes(bytes)))
                    file.delete()
                }

                "String" -> {
                    val bytes = file.readBytes()
                    receive.send(arrayOf(Text(bytes.decodeToString())))
                    file.delete()
                }

                "File" -> {
                    receive.send(arrayOf(Files(file)))
                }
            }
        } catch (_: Exception) {
            file.delete()
            raf.close()
            return@withContext
        }finally {
            map.remove(firstPacket.id)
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
            val result = map.putIfAbsent(packet.id, Channel(Channel.UNLIMITED))
            if (result == null) {
                scope.launch {
                    merger(packet)
                }
            }
            map[packet.id]!!.trySend(packet)
        }
    }

    override fun closeChannel() {
        receive.close()
        rawPackets.close()
        socket.close()
        scope.cancel()
    }
}