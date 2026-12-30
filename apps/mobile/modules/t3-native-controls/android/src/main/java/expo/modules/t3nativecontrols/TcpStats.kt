package expo.modules.t3nativecontrols

import android.os.ParcelFileDescriptor
import androidx.annotation.Keep
import java.net.InetAddress
import java.net.Socket
import java.util.WeakHashMap
import javax.net.SocketFactory

@Keep
internal object TcpStats {
  private val available by lazy { runCatching { System.loadLibrary("t3tcp") }.isSuccess }
  private external fun read(fd: Int): LongArray?
  private val sockets = WeakHashMap<Socket, Int>()

  @Synchronized
  fun track(socket: Socket, call: Int) {
    sockets[socket] = call
  }

  @Synchronized
  fun sampleAll() {
    sockets.entries.removeAll { (socket, _) -> socket.isClosed }
    sockets.forEach { (socket, call) -> sample(socket, call) }
  }

  fun sample(socket: Socket, call: Int) {
    if (!socket.isConnected || socket.isClosed) return
    val data = runCatching {
      if (!available) null else ParcelFileDescriptor.fromSocket(socket)?.use { read(it.fd) }
    }.getOrNull()
    if (data == null) {
      Trace.mark("tcp.unavailable", nowMs(), "call" to call)
      return
    }
    Trace.mark("tcp.sample", nowMs(), "call" to call, "localPort" to socket.localPort,
      "remotePort" to socket.port, "bytesAcked" to data[0].toDouble(), "bytesReceived" to data[1].toDouble(),
      "retransmits" to data[2].toDouble(), "segmentsOut" to data[3].toDouble(), "segmentsIn" to data[4].toDouble(),
      "rttUs" to data[5].toDouble(), "bytesSent" to data[6].toDouble(), "bytesRetransmitted" to data[7].toDouble())
  }
}

// OkHttp suppresses connection events for upgraded sockets. Track its raw TCP socket before TLS.
internal class WebSocketFactory(private val delegate: SocketFactory, private val call: Int) : SocketFactory() {
  override fun createSocket() = delegate.createSocket().also { TcpStats.track(it, call) }
  override fun createSocket(host: String, port: Int) = delegate.createSocket(host, port)
  override fun createSocket(host: InetAddress, port: Int) = delegate.createSocket(host, port)
  override fun createSocket(host: String, port: Int, local: InetAddress, localPort: Int) =
    delegate.createSocket(host, port, local, localPort)
  override fun createSocket(host: InetAddress, port: Int, local: InetAddress, localPort: Int) =
    delegate.createSocket(host, port, local, localPort)
}
