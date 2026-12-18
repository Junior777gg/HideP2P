import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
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
import kotlin.Any
import kotlin.collections.List
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

data class Packet(
    val number: Int,
    val random: Int,
    val id: Int,
    val packetCount: Int,
    val counter: Int,
    val arraySize: Int,
    val className: String,
    val packetType: Int,
    val data: ByteArray
)

interface Message
data class Text(val text: String) : Message
data class Bytes(val bytes: ByteArray) : Message
data class Files(val file: File) : Message

fun ByteArray.putInt(value: Int, offset: Int) {
    this[offset] = (value shr 24).toByte()
    this[offset + 1] = (value shr 16).toByte()
    this[offset + 2] = (value shr 8).toByte()
    this[offset + 3] = value.toByte()
}

fun ByteArray.getInt(offset: Int): Int {
    return ((this[offset].toInt() and 0xFF) shl 24) or
            ((this[offset + 1].toInt() and 0xFF) shl 16) or
            ((this[offset + 2].toInt() and 0xFF) shl 8) or
            (this[offset + 3].toInt() and 0xFF)
}

internal const val maxBytesInPacket = 1040
internal const val maxDataBytes = 1000
internal const val headerSize = 40

internal interface Conductor {
    val send: (plain: ByteArray) -> Unit
    val mailbox: Channel<Packet>
}

internal class Sender(
    val any: Any,
    val arraySize: Int,
    val counter: Int,
    val id: Int,
    val random: Int,
    override val send: (plain: ByteArray) -> Unit
) : Conductor {
    override val mailbox = Channel<Packet>(Channel.UNLIMITED)
    fun start(scope: CoroutineScope, onEnd: () -> Unit) {
        scope.launch {
            try {
                transfer()
                for (packet in mailbox) {
                    when (packet.packetType) {
                        1 -> {
                            sendLostPackets(packet)
                        }

                        2 -> {
                            return@launch
                        }
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                Logger.logger.log { e.printStackTrace() }
            } finally {
                mailbox.close()
                onEnd()
            }
        }
    }

    private fun transfer(nums: List<Int> = listOf()) {
        val buffer = ByteArray(maxBytesInPacket)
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
                if (nums.isNotEmpty()) {
                    if (!nums.contains(number)) {
                        stream.skipNBytes(size.toLong())
                        continue
                    }
                }
                buffer.putInt(number, 0)
                buffer.putInt(random, 4)
                buffer.putInt(id, 8)
                buffer.putInt(packetCount, 12)
                buffer.putInt(counter, 16)
                buffer.putInt(arraySize, 20)
                buffer[25] = 0 //data
                stream.readNBytes(buffer, headerSize, size)
                send(buffer.copyOfRange(0, size + headerSize))
            }
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
        } finally {
            stream.close()
        }
    }

    private fun sendLostPackets(packet: Packet) {
        val data = packet.data
        val nums: List<Int> = buildList {
            for (i in 0 until packet.arraySize) {
                val num = data.getInt(i * 4)
                add(num)
            }
        }
        transfer(nums)
    }
}

internal class Receiver(
    val firstPacket: Packet,
    val tempDir: String,
    val sendLost: Boolean,
    override val send: (plain: ByteArray) -> Unit,
    val onMerge: (id: Int, arraySize: Int, counter: Int, message: Message) -> Unit
) : Conductor {
    override val mailbox = Channel<Packet>(Channel.UNLIMITED)

    private fun getEmptyBits(bitSet: BitSet, limit: Int): Array<Int> {
        val emptyBits = mutableListOf<Int>()
        var int = bitSet.nextClearBit(0)
        while (int < limit) {
            emptyBits.add(int)
            int = bitSet.nextClearBit(int + 1)
        }
        return emptyBits.toTypedArray()
    }

    private fun removeData(random: Int) {
        val buffer = ByteArray(headerSize)
        buffer.putInt(random, 4)
        buffer[25] = 2 //remove data
        send(buffer)
    }

    private fun findLostPackets(numbers: Array<Int>) {
        val buffer = ByteArray(maxBytesInPacket)
        val nums = numbers.take(250)
        val size = nums.size
        buffer.putInt(firstPacket.random, 4)
        buffer.putInt(size, 20)
        buffer[25] = 1 //find lost

        for ((i, num) in nums.withIndex()) {
            buffer.putInt(num, headerSize + i * 4)
        }
        send(buffer.copyOfRange(0, size * 4 + headerSize))
    }

    internal fun merger(scope: CoroutineScope, onEnd: () -> Unit) = scope.launch {
        val file = if (firstPacket.packetCount == 1 && firstPacket.className != "File") {
            null
        } else {
            var tempFile = File(tempDir, Random.nextLong().toString())
            var exist = tempFile.exists()
            while (exist) {
                tempFile = File(tempDir, Random.nextLong().toString() + Random.nextLong().toString())
                exist = tempFile.exists()
            }
            tempFile.createNewFile()
            tempFile
        }
        try {
            if (file != null) {
                val bitset = BitSet(firstPacket.packetCount)
                val raf = RandomAccessFile(file, "rw")
                while (bitset.cardinality() < firstPacket.packetCount) {
                    try {
                        val newPacket = withTimeout(2.seconds) {
                            mailbox.receive()
                        }
                        val data = newPacket.data
                        raf.seek(newPacket.number * 1000L)
                        raf.write(data)
                        bitset.set(newPacket.number)
                    } catch (_: TimeoutCancellationException) {
                        if (sendLost) {
                            val emptyBits = getEmptyBits(bitset, firstPacket.packetCount)
                            findLostPackets(emptyBits)
                            continue
                        } else {
                            raf.close()
                            file.delete()
                            throw UnsupportedOperationException()
                        }
                    }
                }
                raf.close()
            }
            val message = when (firstPacket.className) {
                "String" -> {
                    val bytes = file?.readBytes() ?: firstPacket.data
                    file?.delete()
                    Text(bytes.decodeToString())
                }

                "File" -> {
                    Files(file!!)
                }

                else -> {
                    val bytes = file?.readBytes() ?: firstPacket.data
                    file?.delete()
                    Bytes(bytes)
                }
            }

            onMerge(firstPacket.id, firstPacket.arraySize, firstPacket.counter, message)
        } catch (_: UnsupportedOperationException) {
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
        } finally {
            removeData(firstPacket.random)
            mailbox.close()
            onEnd()
        }
    }
}

class P2PChannel(
    val tempDir: String,
    private val socket: DatagramSocket,
    private val inetSocketAddress: InetSocketAddress,
    val manager: P2PManager,
    val crypto: LocalCrypto,
    val peer: PeerCrypto,
) {
    private val rawPackets = Channel<ByteArray>(Channel.UNLIMITED)
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val sender = ConcurrentHashMap<Int, Sender>()
    private val receiver = ConcurrentHashMap<Int, Receiver>()
    private val _queue = ConcurrentHashMap<Int, MutableMap<Int, Message>>()
    private val queue = Owner(_queue)
    val receive = Channel<Array<Message>>(Channel.UNLIMITED)

    internal inner class Router {
        internal val packets = Channel<Packet>(Channel.UNLIMITED)

        fun sendToR(array: Array<Message>) {
            scope.launch {
                receive.send(array)
                Logger.logger.log { println(array.size) }
            }
        }

        private fun mergeArray(id: Int, arraySize: Int, counter: Int, message: Message) {
            scope.launch {
                if (arraySize == 1) {
                    receive.send(arrayOf(message))
                } else {
                    Logger.logger.log { println(counter) }
                    queue.execute {
                        val result = this.putIfAbsent(id, mutableMapOf())
                        this[id]!![counter] = message
                        Logger.logger.log { println(result?.toSortedMap()) }
                        if (result?.size == arraySize) {
                            sendToR(result.toSortedMap().values.toTypedArray())
                        }
                    }
                }
            }
        }

        init {
            scope.launch {
                for (packet in packets) {
                    try {
                        if (packet.packetType == 1 || packet.packetType == 2) {
                            sender[packet.random]?.mailbox?.trySend(packet)
                        } else {
                            val newReceiver =
                                Receiver(
                                    packet,
                                    tempDir,
                                    manager.sendLost,
                                    { rawSend(it) }) { id, size, counter, message ->
                                    mergeArray(id, size, counter, message)
                                }
                            val result = receiver.putIfAbsent(packet.random, newReceiver)
                            if (result == null) {
                                receiver[packet.random]!!.apply {
                                    merger(scope) {
                                        receiver.remove(packet.random)
                                    }
                                    mailbox.send(packet)
                                }
                            } else {
                                result.mailbox.send(packet)
                            }
                        }
                    } catch (e: Exception) {
                        e.printStackTrace()
                    }
                }
            }
        }
    }

    private val router = Router()
    internal var status = ""

    init {
        scope.launch {
            launch {
                receiveRaw()
            }
            launch {
                receivePacket()
            }
        }
    }

    internal fun rawSend(plain: ByteArray) {
        val encrypted = peer.encrypt(plain)
        socket.send(DatagramPacket(encrypted, encrypted.size, inetSocketAddress))
    }

    internal fun sendFork(bytes: ByteArray) {
        val buffer = ByteArray(bytes.size + headerSize)
        buffer[25] = 3 //fork
        System.arraycopy(bytes, 0, buffer, headerSize, bytes.size)
        rawSend(buffer)
    }

    fun send(vararg data: Any) {
        val id = Random.nextInt()
        for ((counter, one) in data.withIndex()) {
            var random = Random.nextInt()
            var newSender = Sender(one, data.size, counter, id, random) { rawSend(it) }
            var result = sender.putIfAbsent(random, newSender)
            while (result != null) {
                random = Random.nextInt()
                newSender = Sender(one, data.size, counter, id, random) { rawSend(it) }
                result = sender.putIfAbsent(random, newSender)
            }
            newSender.start(scope) {
                sender.remove(random)
            }
        }
    }

    private suspend fun receiveRaw() {
        while (true) {
            try {
                val buffer = ByteArray(1200)
                val datagramPacket = DatagramPacket(buffer, buffer.size)
                socket.receive(datagramPacket)
                status = "first"
                if (datagramPacket.length == 0) continue
                rawPackets.send(buffer.copyOfRange(0, datagramPacket.length))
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

    private fun decodeHeader(buffer: ByteArray): Packet {
        val number: Int = buffer.getInt(0)
        val random: Int = buffer.getInt(4)
        val id: Int = buffer.getInt(8)
        val packetCount: Int = buffer.getInt(12)
        val counter: Int = buffer.getInt(16)
        val arraySize: Int = buffer.getInt(20)
        val packetType: Int = buffer[25].toInt() and 0xFF
        val className = when (buffer[24].toInt() and 0xFF) {
            0 -> "ByteArray"
            1 -> "String"
            2 -> "File"
            else -> "Unknown"
        }
        return Packet(
            number,
            random,
            id,
            packetCount,
            counter,
            arraySize,
            className,
            packetType,
            buffer.copyOfRange(40, buffer.size)
        )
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
            if (packet.packetType == 3) {
                manager.forkInfo[manager.forkId] = packet.data.decodeToString()
                continue
            }
            router.packets.send(packet)
        }
    }

    fun closeChannel() {
        socket.close()
        scope.cancel()
    }
}