package expo.modules.t3nativecontrols

import android.app.Activity
import android.app.Application
import android.content.Context
import android.net.TrafficStats
import android.os.Build
import android.os.Bundle
import android.os.Process
import android.os.SystemClock
import com.facebook.react.modules.network.OkHttpClientProvider
import com.facebook.react.modules.websocket.WebSocketModule
import expo.modules.core.interfaces.ApplicationLifecycleListener
import expo.modules.core.interfaces.Package
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import java.io.IOException
import java.net.InetSocketAddress
import java.net.Proxy
import java.util.concurrent.atomic.AtomicInteger
import okhttp3.Call
import okhttp3.Connection
import okhttp3.EventListener
import okhttp3.Handshake
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response

private fun nowMs() = SystemClock.elapsedRealtimeNanos() / 1e6

private object Trace {
  val ids = AtomicInteger()
  private val entries = ArrayDeque<Map<String, Any>>()
  private var dropped = 0

  @Synchronized
  fun mark(name: String, at: Double = nowMs(), vararg fields: Pair<String, Any>) {
    if (entries.size == 4096) {
      entries.removeFirst()
      dropped++
    }
    entries.addLast(mapOf("at" to at, "event" to name, *fields))
  }

  fun lifecycle(name: String) {
    val at = nowMs()
    val uid = Process.myUid()
    mark(name, at, "uidRxBytes" to TrafficStats.getUidRxBytes(uid).toDouble(),
      "uidTxBytes" to TrafficStats.getUidTxBytes(uid).toDouble())
  }

  @Synchronized
  fun snapshot() = mapOf("dropped" to dropped, "events" to entries.toList())

  @Synchronized
  fun clear() {
    entries.clear()
    dropped = 0
  }
}

private class HttpTiming : EventListener() {
  private val id = Trace.ids.incrementAndGet()
  private fun record(name: String, vararg fields: Pair<String, Any>) =
    Trace.mark(name, nowMs(), "call" to id, *fields)

  override fun callStart(call: Call) {
    val request = call.request()
    val path = request.url.encodedPath
    val route = when {
      path == "/oauth/token" -> "token"
      path.startsWith("/api/auth/websocket-ticket") -> "socket-ticket"
      path == "/api/auth/session" -> "session"
      path == "/api/orchestration/shell" -> "shell"
      path.endsWith("/history") -> "history"
      path.endsWith("/bounded") -> "bounded"
      path.startsWith("/api/auth/") -> "auth"
      path.startsWith("/api/assets/") -> "assets"
      path.startsWith("/api/orchestration/") -> "orchestration"
      path.startsWith("/.well-known/") -> "descriptor"
      else -> "other"
    }
    record("http.start", "method" to request.method, "route" to route)
  }
  override fun dnsStart(call: Call, domainName: String) = record("http.dns.start")
  override fun dnsEnd(call: Call, domainName: String, inetAddressList: List<java.net.InetAddress>) =
    record("http.dns.end")
  override fun connectStart(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy) =
    record("http.connect.start")
  override fun secureConnectStart(call: Call) = record("http.tls.start")
  override fun secureConnectEnd(call: Call, handshake: Handshake?) = record("http.tls.end")
  override fun connectEnd(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy, protocol: Protocol?) =
    record("http.connect.end")
  override fun connectionAcquired(call: Call, connection: Connection) = record("http.acquired")
  override fun requestHeadersEnd(call: Call, request: Request) = record("http.headers.sent")
  override fun requestBodyEnd(call: Call, byteCount: Long) = record("http.body.sent", "bytes" to byteCount.toDouble())
  override fun responseHeadersEnd(call: Call, response: Response) = record("http.headers.received", "status" to response.code)
  override fun responseBodyEnd(call: Call, byteCount: Long) = record("http.body.received", "bytes" to byteCount.toDouble())
  override fun callEnd(call: Call) = record("http.end")
  override fun callFailed(call: Call, ioe: IOException) = record("http.failed")
}

class T3TrafficTracePackage : Package, ApplicationLifecycleListener, Application.ActivityLifecycleCallbacks {
  override fun createApplicationLifecycleListeners(context: Context) = listOf(this)

  override fun onCreate(application: Application) {
    if (Build.VERSION.SDK_INT >= 33) {
      Trace.mark("process.requested", Process.getStartRequestedElapsedRealtime().toDouble())
    }
    Trace.mark("process.start", Process.getStartElapsedRealtime().toDouble())
    Trace.lifecycle("application.create")
    application.registerActivityLifecycleCallbacks(this)
    // Expo fetch builds its own client from this factory and bypasses NetworkingModule.
    // Only one OkHttp cache may own the app's HTTP cache directory.
    val cache by lazy { OkHttpClientProvider.createClientBuilder(application).build().cache }
    OkHttpClientProvider.setOkHttpClientFactory {
      OkHttpClientProvider.createClientBuilder()
        .cache(cache)
        .eventListenerFactory { HttpTiming() }
        .build()
    }
    // OkHttp disables EventListener on a WebSocket. An application interceptor sees its upgrade.
    WebSocketModule.setCustomClientBuilder { builder ->
      builder.cache(null).addInterceptor { chain ->
        val id = Trace.ids.incrementAndGet()
        Trace.mark("ws.upgrade.start", nowMs(), "call" to id)
        try {
          chain.proceed(chain.request()).also {
            Trace.mark("ws.upgrade.end", nowMs(), "call" to id, "status" to it.code)
          }
        } catch (error: IOException) {
          Trace.mark("ws.upgrade.failed", nowMs(), "call" to id)
          throw error
        }
      }
    }
  }

  override fun onActivityPreCreated(activity: Activity, state: Bundle?) = Trace.mark("activity.preCreate")
  override fun onActivityCreated(activity: Activity, state: Bundle?) = Trace.mark("activity.created")
  override fun onActivityPreStarted(activity: Activity) = Trace.mark("activity.preStart")
  override fun onActivityStarted(activity: Activity) = Trace.mark("activity.started")
  override fun onActivityPreResumed(activity: Activity) = Trace.mark("activity.preResume")
  override fun onActivityResumed(activity: Activity) = Trace.lifecycle("activity.resumed")
  override fun onActivityPaused(activity: Activity) = Trace.lifecycle("activity.paused")
  override fun onActivityStopped(activity: Activity) = Trace.mark("activity.stopped")
  override fun onActivityDestroyed(activity: Activity) = Trace.mark("activity.destroyed")
  override fun onActivitySaveInstanceState(activity: Activity, state: Bundle) = Unit
}

class T3TrafficTraceModule : Module() {
  override fun definition() = ModuleDefinition {
    Name("T3TrafficTrace")
    Function("nowMs") { nowMs() }
    Function("clear") { Trace.clear() }
    AsyncFunction("snapshot") {
      Trace.lifecycle("trace.export")
      Trace.snapshot()
    }
  }
}
