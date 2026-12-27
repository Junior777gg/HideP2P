import java.io.File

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

internal fun ByteArray.putInt(value: Int, offset: Int) {
    this[offset] = (value shr 24).toByte()
    this[offset + 1] = (value shr 16).toByte()
    this[offset + 2] = (value shr 8).toByte()
    this[offset + 3] = value.toByte()
}

internal fun ByteArray.getInt(offset: Int): Int {
    return ((this[offset].toInt() and 0xFF) shl 24) or
            ((this[offset + 1].toInt() and 0xFF) shl 16) or
            ((this[offset + 2].toInt() and 0xFF) shl 8) or
            (this[offset + 3].toInt() and 0xFF)
}

internal fun decodeHeader(buffer: ByteArray): Packet {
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

internal fun createACK(id: Int, counter: Int): ByteArray {
    val buffer = ByteArray(headerSize)
    buffer.putInt(id, 8)
    buffer.putInt(counter, 16)
    buffer[25] = ACK.toByte()
    return(buffer)
}

internal const val maxBytesInPacket = 1040
internal const val maxDataBytes = 1000
internal const val headerSize = 40
internal const val DATA = 0
internal const val LOST_PACKETS = 1
internal const val ACK = 2
internal const val FORK = 3
internal const val DISCONNECT = 4
internal const val GET_NEW = 5
internal const val REQUEST_ACK = 6