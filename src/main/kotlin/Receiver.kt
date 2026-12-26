import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeout
import java.io.File
import java.io.RandomAccessFile
import java.util.BitSet
import java.util.concurrent.ConcurrentHashMap
import kotlin.collections.set
import kotlin.coroutines.cancellation.CancellationException
import kotlin.random.Random
import kotlin.time.Duration.Companion.seconds

internal class Receiver(
    val firstPacket: Packet,
    val tempDir: String,
    val sendLost: Boolean,
    val send: (plain: ByteArray) -> Unit,
    val getNew: (counter: Int) -> Unit,
    val onMerge: (counter: Int, message: Message) -> Unit
) {
    /*TODO ДОПИСАТЬ ЗАПРОС АСК, И ОБРАБОТКУ ЗАПРОСА, ПРОВЕРИТЬ КОД, ПРОТЕСТИРОВАТЬ, ВРОДЕ ВСЕ.*/
    val mailbox = Channel<Packet>(Channel.UNLIMITED)
    private val flag = Channel<Boolean>(Channel.UNLIMITED)
    private var attempts = 0

    fun start(scope: CoroutineScope, onEnd: () -> Unit) = scope.launch {
        merger(scope){
            mailbox.close()
            flag.close()
            onEnd()
        }
        for (bool in flag) {
            attempts++
            merger(scope) {
                mailbox.close()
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

    private fun findLostPackets(numbers: Array<Int>) {
        val buffer = ByteArray(maxBytesInPacket)
        val nums = numbers.take(250)
        val size = nums.size
        buffer.putInt(firstPacket.id, 8)
        buffer.putInt(firstPacket.counter, 16)
        buffer.putInt(size, 20)
        buffer[25] = LOST_PACKETS.toByte()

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
        val raf = if (file != null){
            RandomAccessFile(file, "rw")
        }else{
            null
        }
        try {
            if (file != null) {
                val bitset = BitSet(firstPacket.packetCount)
                while (bitset.cardinality() < firstPacket.packetCount) {
                    try {
                        val newPacket = withTimeout(2.seconds) {
                            mailbox.receive()
                        }
                        val data = newPacket.data
                        raf!!.seek(newPacket.number * 1000L)
                        raf.write(data)
                        bitset.set(newPacket.number)
                    } catch (_: TimeoutCancellationException) {
                        if (sendLost) {
                            val emptyBits = getEmptyBits(bitset, firstPacket.packetCount)
                            findLostPackets(emptyBits)
                            continue
                        } else {
                            raf!!.close()
                            file.delete()
                            throw UnsupportedOperationException()
                        }
                    }
                }
                raf!!.close()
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
            send(createACK(firstPacket.id, firstPacket.counter))
            mailbox.close()
            onEnd()
        } catch (e: CancellationException) {
            throw e
        } catch (_: UnsupportedOperationException) {
            send(createACK(firstPacket.id, firstPacket.counter))
            mailbox.close()
            onEnd()
        } catch (e: Exception) {
            Logger.logger.log { e.printStackTrace() }
            file?.delete()
            if (attempts < 2) {
                getNew(firstPacket.counter)
                flag.trySend(false)
            } else {
                onMerge(firstPacket.counter, Error("Couldnt merge data"))
                send(createACK(firstPacket.id, firstPacket.counter))
                mailbox.close()
                onEnd()
            }
        } finally {
            raf?.close()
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
        buffer[25] = GET_NEW.toByte()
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
                                alarms.trySend(false)
                            }
                            receiver[packet.counter] = newReceiver
                            newReceiver.mailbox.trySend(packet)
                        } else {
                            receiver[packet.counter]!!.mailbox.trySend(packet)
                        }
                    }
                }catch (_: TimeoutCancellationException) {
                    alarms.trySend(true)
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

