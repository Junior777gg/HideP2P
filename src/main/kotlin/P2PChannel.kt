import kotlinx.coroutines.channels.Channel
import java.net.DatagramPacket
import java.net.DatagramSocket
import java.net.InetSocketAddress

interface PublicP2PChannel {
    val tempDir: String
    val receive: Channel<Array<Message>>

    suspend fun send(vararg data: Any)
    fun closeChannel()
}

internal interface PrivateP2PChannel: PublicP2PChannel {
    val manager: P2PManager
    val socket: DatagramSocket
    val inetSocketAddress: InetSocketAddress
    val crypto: LocalCrypto
    val peer: PeerCrypto
    var status: String

    fun sendFork(bytes: ByteArray){
        val buffer = ByteArray(bytes.size + headerSize)
        buffer[25] = FORK.toByte()
        System.arraycopy(bytes, 0, buffer, headerSize, bytes.size)
        rawSend(buffer)
    }

    fun rawSend(plain: ByteArray) {
        val encrypted = peer.encrypt(plain)
        socket.send(DatagramPacket(encrypted, encrypted.size, inetSocketAddress))
    }

    fun sendDisconnect(){
        val buffer = ByteArray(headerSize)
        buffer[25] = DISCONNECT.toByte()
        rawSend(buffer)
    }

}