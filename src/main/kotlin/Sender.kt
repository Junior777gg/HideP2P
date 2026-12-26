import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import java.io.ByteArrayInputStream
import java.io.File
import kotlin.coroutines.cancellation.CancellationException
import kotlin.io.inputStream
import kotlin.time.Duration.Companion.seconds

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
                launch {
                    for (packet in mailbox) {
                        when (packet.packetType) {
                            LOST_PACKETS -> {
                                sendLostPackets(packet)
                            }

                            ACK -> {
                                return@launch
                            }

                            GET_NEW -> {
                                transfer()
                            }
                        }

                    }}
                launch {
                    delay(7)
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
                buffer[25] = DATA.toByte()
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
                            alarms.trySend(false)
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
                    delay(1.seconds)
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