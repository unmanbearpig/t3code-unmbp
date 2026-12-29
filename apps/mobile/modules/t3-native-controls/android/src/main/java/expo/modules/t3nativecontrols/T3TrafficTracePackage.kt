package expo.modules.t3nativecontrols

import android.app.Activity
import android.app.Application
import android.content.Context
import android.net.TrafficStats
import android.os.Build
import android.os.Bundle
import android.os.Process
import android.os.SystemClock
import android.webkit.WebResourceRequest
import android.webkit.WebResourceResponse
import android.webkit.WebView
import android.webkit.WebViewClient
import com.reactnativecommunity.webview.RNCWebViewClient
import java.util.UUID
import javax.net.SocketFactory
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

internal fun nowMs() = SystemClock.elapsedRealtimeNanos() / 1e6

internal object Trace {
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
    TcpStats.sampleAll()
    mark(name, at, "uidRxPackets" to TrafficStats.getUidRxPackets(uid).toDouble(),
      "uidTxPackets" to TrafficStats.getUidTxPackets(uid).toDouble(), "uidRxBytes" to TrafficStats.getUidRxBytes(uid).toDouble(),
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

// Asset URLs and auth links can contain credentials even in the path.
private val threadPath = Regex("/api/orchestration/threads/([^/]{1,512})/(bounded|history)")
private fun safePath(path: String) = when {
  threadPath.matches(path) -> path
  path.startsWith("/api/assets/") -> "/api/assets/*"
  path.startsWith("/api/auth/websocket-ticket/") -> "/api/auth/websocket-ticket/*"
  path in setOf("/ws", "/oauth/token", "/.well-known/t3/environment",
    "/api/auth/session", "/api/orchestration/shell", "/") -> path
  else -> "/*"
}

private object WebTraffic : WebViewClient() {
  private fun record(event: String, view: WebView, url: android.net.Uri, vararg fields: Pair<String, Any>) {
    if (url.scheme != "https" && url.scheme != "http") return
    Trace.mark(event, nowMs(), "webView" to System.identityHashCode(view),
      "hostname" to (url.host ?: ""), "port" to url.port, "path" to safePath(url.encodedPath.orEmpty()), *fields)
  }

  override fun shouldInterceptRequest(view: WebView, request: WebResourceRequest): WebResourceResponse? {
    record("webview.request", view, request.url, "method" to request.method, "main" to request.isForMainFrame)
    return null
  }

  override fun onPageFinished(view: WebView, url: String?) {
    if (url != null) record("webview.finished", view, android.net.Uri.parse(url))
  }

  override fun onReceivedHttpError(view: WebView, request: WebResourceRequest, response: WebResourceResponse) =
    record("webview.httpError", view, request.url, "status" to response.statusCode)

  @Deprecated("WebView forwards legacy errors here")
  override fun onReceivedError(view: WebView, code: Int, description: String?, failingUrl: String?) {
    if (failingUrl != null) record("webview.failed", view, android.net.Uri.parse(failingUrl), "code" to code)
  }
}

private val parentHeader = Regex("00-([a-f0-9]{32})-([a-f0-9]{16})-[a-f0-9]{2}")
private fun Request.traceFields(): Array<Pair<String, Any>> {
  val parent = parentHeader.matchEntire(header("traceparent").orEmpty()) ?: return emptyArray()
  return arrayOf("traceId" to parent.groupValues[1], "spanId" to parent.groupValues[2])
}

private fun Request.withTrace(): Request {
  if (header("traceparent") != null || safePath(url.encodedPath) in setOf("/*", "/")) return this
  val trace = UUID.randomUUID().toString().replace("-", "")
  val span = UUID.randomUUID().toString().replace("-", "").take(16)
  return newBuilder().header("traceparent", "00-$trace-$span-01").build()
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
    record("http.start", "method" to request.method, "route" to route,
      "hostname" to request.url.host, "port" to request.url.port, "path" to safePath(path),
      "threadId" to (threadPath.matchEntire(path)?.let { android.net.Uri.decode(it.groupValues[1]) } ?: ""))
  }
  override fun connectFailed(call: Call, inetSocketAddress: InetSocketAddress, proxy: Proxy, protocol: Protocol?, ioe: IOException) =
    record("http.connect.failed", "error" to ioe.javaClass.simpleName)
  override fun connectionReleased(call: Call, connection: Connection) {
    TcpStats.sample(connection.socket(), id)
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
  override fun connectionAcquired(call: Call, connection: Connection) {
    record("http.acquired", "localPort" to connection.socket().localPort, "protocol" to connection.protocol().toString())
    TcpStats.sample(connection.socket(), id)
  }
  override fun requestHeadersEnd(call: Call, request: Request) = record("http.headers.sent", *request.traceFields())
  override fun requestBodyEnd(call: Call, byteCount: Long) = record("http.body.sent", "bytes" to byteCount.toDouble())
  override fun responseHeadersEnd(call: Call, response: Response) = record("http.headers.received", "status" to response.code)
  override fun responseBodyEnd(call: Call, byteCount: Long) = record("http.body.received", "bytes" to byteCount.toDouble())
  override fun callEnd(call: Call) = record("http.end")
  override fun callFailed(call: Call, ioe: IOException) =
    record("http.failed", "canceled" to call.isCanceled(), "error" to ioe.javaClass.simpleName,
      "timeout" to (ioe is java.io.InterruptedIOException))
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
    RNCWebViewClient.trafficObserver = WebTraffic
    // Expo fetch builds its own client from this factory and bypasses NetworkingModule.
    // Only one OkHttp cache may own the app's HTTP cache directory.
    val cache by lazy { OkHttpClientProvider.createClientBuilder(application).build().cache }
    OkHttpClientProvider.setOkHttpClientFactory {
      OkHttpClientProvider.createClientBuilder()
        .cache(cache)
        .addInterceptor { chain -> chain.proceed(chain.request().withTrace()) }
        .eventListenerFactory { HttpTiming() }
        .build()
    }
    // OkHttp disables EventListener on a WebSocket. An application interceptor sees its upgrade.
    WebSocketModule.setCustomClientBuilder { builder ->
      val id = Trace.ids.incrementAndGet()
      builder.socketFactory(WebSocketFactory(SocketFactory.getDefault(), id)).cache(null).addInterceptor { chain ->
        val request = chain.request().withTrace()
        Trace.mark("ws.upgrade.start", nowMs(), "call" to id, "hostname" to request.url.host,
          "port" to request.url.port, "path" to safePath(request.url.encodedPath),
          "nativeSocket" to (request.tag() as? Int ?: -1), *request.traceFields())
        try {
          chain.proceed(request).also {
            TcpStats.sampleAll()
            Trace.mark("ws.upgrade.end", nowMs(), "call" to id, "status" to it.code)
          }
        } catch (error: IOException) {
          Trace.mark("ws.upgrade.failed", nowMs(), "call" to id, "error" to error.javaClass.simpleName)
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
    AsyncFunction("sample") { Trace.lifecycle("traffic.sample") }
    AsyncFunction("snapshot") {
      Trace.lifecycle("trace.export")
      Trace.snapshot()
    }
  }
}
