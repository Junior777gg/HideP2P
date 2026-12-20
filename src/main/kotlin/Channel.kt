import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.isActive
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
import kotlin.collections.set
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

data class Packet(
    val number: Int,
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
data class Error(val error: String) : Message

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

internal class Sender(
    val any: Any,
    val arraySize: Int,
    val counter: Int,
    val id: Int,
    val send: (plain: ByteArray) -> Unit
) {
    val mailbox = Channel<Packet>(Channel.UNLIMITED)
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

                        5 -> {
                            transfer()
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
    val send: (plain: ByteArray) -> Unit,
    val getNew: (counter: Int) -> Unit,
    val onMerge: (counter: Int, message: Message) -> Unit
) {
    val mailbox = Channel<Packet>(Channel.UNLIMITED)
    private val flag = Channel<Boolean>(Channel.UNLIMITED)
    private var attempts = 0

    fun start(scope: CoroutineScope, onEnd: () -> Unit) = scope.launch {
        merger(scope, onEnd)
        for (bool in flag) {
            attempts++
            merger(scope) {
                flag.close()
                onEnd()
            }
        }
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

    private fun removeData() {
        val buffer = ByteArray(headerSize)
        buffer.putInt(firstPacket.id, 8)
        buffer.putInt(firstPacket.counter, 16)
        buffer[25] = 2 //remove data
        send(buffer)
    }

    private fun findLostPackets(numbers: Array<Int>) {
        val buffer = ByteArray(maxBytesInPacket)
        val nums = numbers.take(250)
        val size = nums.size
        buffer.putInt(firstPacket.id, 8)
        buffer.putInt(firstPacket.counter, 16)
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
        val raf = RandomAccessFile(file, "rw")
        try {
            if (file != null) {
                val bitset = BitSet(firstPacket.packetCount)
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
            onMerge(firstPacket.counter, message)
            removeData()
            mailbox.close()
            onEnd()
        } catch (e: CancellationException) {
            throw e
        } catch (_: UnsupportedOperationException) {
            removeData()
            mailbox.close()
            onEnd()
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
            file?.delete()
            if (attempts < 2) {
                getNew(firstPacket.counter)
                flag.send(false)
            } else {
                onMerge(firstPacket.counter, Error("Couldnt merge data"))
                removeData()
                mailbox.close()
                onEnd()
            }
        } finally {
            raf.close()
        }
    }
}

internal class SendGroup(val id: Int, val data: Array<out Any>, val send: (plain: ByteArray) -> Unit) {
    val mailbox = Channel<Packet>(Channel.UNLIMITED)
    private val senders = Owner(mutableMapOf<Int, Sender>())
    private val alarms = Channel<Boolean>(Channel.UNLIMITED)


    fun start(scope: CoroutineScope, onEnd: () -> Unit) {
        scope.launch {
            launch {
                for ((counter, one) in data.withIndex()) {
                    val sender = Sender(one, data.size, counter, id) { send(it) }.also {
                        senders.execute { this[counter] = it }
                    }
                    sender.start(scope) {
                        scope.launch {
                            senders.execute {
                                remove(sender.counter)
                            }
                            alarms.send(false)
                        }
                    }
                }
            }
            launch {
                for (packet in mailbox) {
                    senders.execute {
                        this[packet.counter]?.mailbox?.trySend(packet)
                    }
                }
            }
            launch {
                for (alarm in alarms) {
                    when {
                        senders.execute { size } == 0 -> {
                            mailbox.close()
                            alarms.close()
                            senders.close()
                            onEnd()
                        }
                    }
                }
            }
        }
    }
}

internal class ReceiveGroup(
    val tempDir: String,
    val sendLost: Boolean,
    val arraySize: Int,
    val id: Int,
    val send: (plain: ByteArray) -> Unit
) {
    val mailbox = Channel<Packet>(Channel.UNLIMITED)
    private val receiver = ConcurrentHashMap<Int, Receiver>()
    private val sortedMessages = ConcurrentHashMap<Int, Message>()
    private val alarms = Channel<Boolean>(Channel.UNLIMITED)

    private fun getNew(counter: Int) {
        val buffer = ByteArray(headerSize)
        buffer.putInt(id, 8)
        buffer.putInt(counter, 16)
        buffer[25] = 5 //rerecive data
        send(buffer)
    }

    fun start(scope: CoroutineScope, onEnd: (messages: Array<Message>) -> Unit) = scope.launch {
        launch {
            while (isActive) {
                try {
                    withTimeout(10.seconds) {
                        val packet = mailbox.receive()
                        if (receiver[packet.counter] == null) {
                            val newReceiver =
                                Receiver(packet, tempDir, sendLost, send, { getNew(it) }) { counter, message ->
                                    sortedMessages[counter] = message
                                }
                            newReceiver.start(scope) {
                                CoroutineScope(Dispatchers.Default).launch {
                                    alarms.send(false)
                                }
                            }
                            receiver[packet.counter] = newReceiver
                            newReceiver.mailbox.send(packet)
                        } else {
                            receiver[packet.counter]!!.mailbox.send(packet)
                        }
                    }
                }catch (_: TimeoutCancellationException) {
                    alarms.send(true)
                }
            }
        }
        launch {
            for (alarm in alarms) {
                when {
                    alarm -> {
                        for (counter in 0 until arraySize) {
                            if (receiver[counter] == null) {
                                getNew(counter)
                            }
                        }
                    }

                    sortedMessages.size == arraySize -> {
                        mailbox.close()
                        alarms.close()
                        onEnd(sortedMessages.toSortedMap().values.toTypedArray())
                    }
                }
            }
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
    private val sendGroups = Owner(mutableMapOf<Int, SendGroup>())
    private val receiveGroups = Owner(mutableMapOf<Int, ReceiveGroup>())
    val receive = Channel<Array<Message>>(Channel.UNLIMITED)

    internal inner class Router {
        internal val packets = Channel<Packet>(Channel.UNLIMITED)

        init {
            scope.launch {
                for (packet in packets) {
                    try {
                        if (packet.packetType == 1 || packet.packetType == 2 || packet.packetType == 5) {
                            sendGroups.execute {
                                this[packet.id]?.mailbox?.trySend(packet)
                            }
                        } else {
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
                                                    receive.send(it)
                                                    receiveGroups.execute {
                                                        remove(group.id)
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            receiveGroup.mailbox.send(packet)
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

    private val router = Router()
    internal var status = ""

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

    internal fun senDisconnect() {
        val buffer = ByteArray(headerSize)
        buffer[25] = 4 //disconnect
        rawSend(buffer)
    }

    suspend fun send(vararg data: Any) {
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
            if (packet.packetType == 4) {
                CoroutineScope(Dispatchers.Default).launch {
                    manager.breakConnection(false)
                }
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