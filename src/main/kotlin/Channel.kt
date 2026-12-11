import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableSharedFlow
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
import kotlin.Any
import kotlin.collections.List
import kotlin.math.ceil
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

data class Packet(
    val id: Int,
    val random: Int,
    val dataCount: Int,
    val packetType: Int,
    val className: String,
    val number: Int,
    val dataCounter: Int,
    val packetCount: Int,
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

fun ByteArray.put2Bytes(value: Int, offset: Int) {
    this[offset] = (value shr 8).toByte()
    this[offset + 1] = value.toByte()
}

fun ByteArray.getInt(offset: Int): Int {
    return ((this[offset].toInt() and 0xFF) shl 24) or
            ((this[offset + 1].toInt() and 0xFF) shl 16) or
            ((this[offset + 2].toInt() and 0xFF) shl 8) or
            (this[offset + 3].toInt() and 0xFF)
}

class P2PChannel(
    val tempDir: String,
    private val socket: DatagramSocket,
    private val inetSocketAddress: InetSocketAddress,
    val manager: P2PManager,
    val crypto: LocalCrypto,
    val peer: PeerCrypto,

    ) {
    private val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val map = ConcurrentHashMap<Int, Channel<Packet>>()
    private val sendData = ConcurrentHashMap<Int, Any>()
    private val savedMessages = ConcurrentHashMap<Int, MutableMap<Int, Message>>()
    private val rawPackets = Channel<ByteArray>(Channel.UNLIMITED)

    val receiver = MutableSharedFlow<Array<Message>>(1000)
    internal var status = ""

    init {
        scope.launch(CoroutineExceptionHandler { _, throwable ->
            Logger.logger.log { throwable.printStackTrace() }
        }) {
            launch {
                receiveRaw()
            }
            launch {
                receivePacket()
            }
        }
    }

    private suspend fun currentQueue(id: Int, size: Int, num: Int, message: Message) = withContext(Dispatchers.IO) {
        if (size == 1) {
            receiver.emit(arrayOf(message))
            return@withContext
        }
        if (savedMessages[id] == null) {
            savedMessages.getOrPut(id) { mutableMapOf() }!![num] = message
        } else {
            if (savedMessages[id]!!.size < size - 1) {
                savedMessages.getOrPut(id) { mutableMapOf() }!![num] = message
            } else {
                savedMessages.getOrPut(id) { mutableMapOf() }!![num] = message
                val list = buildList {
                    for (i in 0 until size) {
                        add(savedMessages[id]!![i]!!)
                    }
                }
                savedMessages.remove(id)
                receiver.emit(list.toTypedArray())
            }
        }
    }

    private fun rawSend(plain: ByteArray) {
        val enc = peer.encrypt(plain)
        socket.send(DatagramPacket(enc, enc.size, inetSocketAddress))
    }

    internal suspend fun sendFork(bytes: ByteArray) = withContext(Dispatchers.IO) {
        val buffer = ByteArray(bytes.size + 20)
        buffer[13] = 3 //fork
        System.arraycopy(bytes, 0, buffer, 20, bytes.size)
        rawSend(buffer)
    }

    suspend fun sendPing() = withContext(Dispatchers.IO) {
        socket.send(DatagramPacket(byteArrayOf(), 0, inetSocketAddress))
    }

    private suspend fun sendData(
        any: Any,
        counter: Int,
        id: Int,
        arraySize: Int,
        random: Int,
        nums: List<Int> = listOf()
    ) = withContext(Dispatchers.IO) {
        val buffer = ByteArray(1020)
        sendData[random] = any
        val stream = when (any) {
            is ByteArray -> {
                buffer[12] = 0
                ByteArrayInputStream(any)
            }

            is String -> {
                buffer[12] = 1
                ByteArrayInputStream(any.encodeToByteArray())
            }

            is File -> {
                buffer[12] = 2
                any.inputStream()
            }

            else -> return@withContext
        }
        try {
            val dataSize = stream.available()
            val packetCount = ceil(dataSize.toFloat() / (1000f)).toInt()
            for (i in 0 until packetCount) {
                val size = minOf(1000, (dataSize - 1000 * i))
                if (nums.isNotEmpty()) {
                    if (!nums.contains(i)) {
                        stream.skipNBytes(size.toLong())
                        continue
                    }
                }
                buffer.putInt(i, 0)
                buffer.put2Bytes(random, 4)
                buffer.putInt(packetCount, 6)
                buffer[14] = counter.toByte()
                buffer[13] = 0 //data
                buffer.put2Bytes(id, 15)
                buffer[17] = arraySize.toByte()
                stream.readNBytes(buffer, 20, size)
                rawSend(buffer.copyOfRange(0, size + 20))
                if (packetCount == 1) {
                    launch {
                        repeat(3) {
                            delay(5.seconds)
                            if (sendData.containsKey(random)) {
                                rawSend(buffer.copyOfRange(0, size + 20))
                            }
                        }
                    }
                }
            }
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
        } finally {
            stream.close()
        }
    }

    suspend fun send(vararg data: Any): Int = withContext(Dispatchers.IO) {
        val id = Random.nextInt(65536)
        for ((counter, one) in data.withIndex()) {
            launch {
                val random = Random.nextInt(65536)
                sendData(any = one, counter = counter, id = id, random = random, arraySize = data.size)
            }
            delay(5)
        }
        return@withContext 0
    }

    private fun decodeHeader(buffer: ByteArray): Packet {
        val number = buffer.getInt(0)
        val id = ((buffer[15].toInt() and 0xff) shl 8) or (buffer[16].toInt() and 0xff)
        val random = ((buffer[4].toInt() and 0xff) shl 8) or (buffer[5].toInt() and 0xff)
        val count = buffer.getInt(6)
        val data = buffer.copyOfRange(20, buffer.size)
        val className = when (buffer[12].toInt() and 0xFF) {
            0 -> "ByteArray"
            1 -> "String"
            2 -> "File"
            else -> "Unknown"
        }
        val type = buffer[13].toInt() and 0xFF
        val counter = buffer[14].toInt() and 0xFF
        val dataCount = buffer[17].toInt() and 0xFF
        return Packet(id, random, dataCount, type, className, number, counter, count, data)
    }

    private suspend fun findLostPackets(
        packet: Packet,
        numbers: Array<Int>,
    ) = withContext(
        Dispatchers.IO
    ) {
        val size = numbers.size
        val buffer = ByteArray(1020)
        val nums = numbers.take(250)
        buffer.put2Bytes(packet.random, 4)
        buffer.putInt(size, 6)
        buffer[13] = 1 //find lost

        for ((i, num) in nums.withIndex()) {
            if (i > 249) {
                break
            }
            buffer.putInt(num, 20 + i * 4)
        }
        rawSend(buffer.copyOfRange(0, size * 4 + 20))
    }

    private suspend fun sendLostPackets(packet: Packet) = withContext(Dispatchers.IO) {
        Logger.logger.log { println("lost packets") }
        val data = packet.data
        val nums: List<Int> = buildList {
            for (i in 0 until packet.packetCount) {
                val num = data.getInt(i * 4)
                add(num)
            }
        }
        val message = sendData[packet.random]!!
        val random = packet.random
        sendData(
            any = message,
            random = random,
            nums = nums,
            id = packet.id,
            counter = packet.dataCounter,
            arraySize = packet.dataCount
        )
    }

    private fun getEmptyBits(bitSet: BitSet, limit: Int): Array<Int> {
        val emptyBits = mutableListOf<Int>()
        var int = bitSet.nextClearBit(0)
        while (int < limit) {
            emptyBits.add(int)
            int = bitSet.nextClearBit(int + 1)
        }
        return emptyBits.toTypedArray()
    }

    private suspend fun removeData(random: Int) = withContext(Dispatchers.IO) {
        val buffer = ByteArray(20)
        buffer.put2Bytes(random, 4)
        buffer[13] = 2 //remove data
        rawSend(buffer)
    }

    private suspend fun merger(packet: Packet) =
        withContext(Dispatchers.IO) {
            val channel = map[packet.random]!!
            val file = File(tempDir, Random.nextLong().toString()).apply {
                createNewFile()
            }
            val bitset = BitSet(packet.packetCount)
            val raf = RandomAccessFile(file, "rw")
            while (bitset.cardinality() < packet.packetCount) {
                try {
                    val newPacket = withTimeout(2.seconds) {
                        channel.receive()
                    }
                    Logger.logger.log { println(newPacket.number) }
                    val data = newPacket.data
                    raf.seek(newPacket.number * 1000L)
                    raf.write(data)
                    bitset.set(newPacket.number)
                } catch (_: TimeoutCancellationException) {
                    if (manager.sendLost) {
                        val emptyBits = getEmptyBits(bitset, packet.packetCount)
                        findLostPackets(packet, emptyBits)
                        continue
                    } else {
                        raf.close()
                        file.delete()
                        removeData(packet.random)
                        map.remove(packet.random)
                        return@withContext
                    }
                }
            }
            raf.close()
            removeData(packet.random)
            when (packet.className) {
                "ByteArray" -> {
                    val bytes = file.readBytes()
                    currentQueue(packet.id, packet.dataCount, packet.dataCounter, Bytes(bytes))
                    file.delete()
                }

                "String" -> {
                    val bytes = file.readBytes()
                    currentQueue(packet.id, packet.dataCount, packet.dataCounter, Text(bytes.decodeToString()))
                    file.delete()
                }

                "File" -> {
                    currentQueue(packet.id, packet.dataCount, packet.dataCounter, Files(file))
                }
            }
            map.remove(packet.random)
        }

    private suspend fun receiveRaw() = withContext(Dispatchers.IO) {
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

    private suspend fun receivePacket() = withContext(Dispatchers.IO) {
        while (true) {
            val buffer = rawPackets.receive()
            val plain = try {
                crypto.decrypt(buffer)
            } catch (_: Exception) {
                continue
            }
            if (plain.size < 20) continue
            val packet = decodeHeader(plain)
            if (packet.packetType == 1) {
                sendLostPackets(packet)
                continue
            }
            if (packet.packetType == 2) {
                sendData.remove(packet.random)
                continue
            }
            if (packet.packetType == 3) {
                manager.forkInfo[manager.forkId] = packet.data.decodeToString()
                continue
            }
            if (packet.packetCount == 1) {
                launch {
                    val message = when (packet.className) {
                        "ByteArray" -> {
                            Bytes(packet.data)
                        }

                        "String" -> {
                            Text(packet.data.decodeToString())
                        }

                        "File" -> {
                            val file = File(tempDir, Random.nextLong().toString()).apply {
                                createNewFile()
                                writeBytes(packet.data)
                            }
                            Files(file)
                        }

                        else -> return@launch
                    }
                    currentQueue(packet.id, packet.dataCount, packet.dataCounter, message)
                    removeData(packet.random)
                }
            } else if (map[packet.random] == null) {
                if (packet.dataCount != 0) {
                    map.putIfAbsent(packet.random, Channel(Channel.UNLIMITED))
                    map[packet.random]!!.send(packet)
                    launch {
                        merger(packet)
                    }
                }
            } else if (map[packet.random] != null) {
                map[packet.random]!!.send(packet)
            }
        }
    }

    fun closeChannel() {
        socket.close()
        scope.cancel()
    }
}