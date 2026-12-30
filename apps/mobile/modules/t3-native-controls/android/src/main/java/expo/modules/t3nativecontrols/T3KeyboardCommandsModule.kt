package expo.modules.t3nativecontrols

import android.content.Context
import android.os.SystemClock
import android.view.KeyEvent
import android.view.Window
import expo.modules.kotlin.AppContext
import expo.modules.kotlin.modules.Module
import expo.modules.kotlin.modules.ModuleDefinition
import expo.modules.kotlin.viewevent.EventDispatcher
import expo.modules.kotlin.views.ExpoView

class T3KeyboardCommandsModule : Module() {
  override fun definition() = ModuleDefinition {
    Name("T3KeyboardCommands")

    View(T3KeyboardCommandsView::class) {
      Prop("enabledCommands") { view: T3KeyboardCommandsView, commands: List<String> ->
        view.enabledCommands = commands.toSet()
      }
      Prop("leaderConfig") { view: T3KeyboardCommandsView, config: Map<String, Any?>? ->
        view.setLeaderConfig(config)
      }
      Events("onCommand")
    }
  }
}

class T3KeyboardCommandsView(
  context: Context,
  appContext: AppContext
) : ExpoView(context, appContext) {
  private val onCommand by EventDispatcher()
  var enabledCommands = emptySet<String>()
  private val jumpModifier = JumpModifierTracker { held ->
    if (held && !enabledCommands.contains("thread.jump.1")) return@JumpModifierTracker false
    onCommand(mapOf("command" to if (held) "threadJumpHold" else "threadJumpRelease"))
    true
  }

  private var keyCapture: KeyCaptureCallback? = null
  private var leaderConfig: Map<String, Any?>? = null
  private var leaderDeadline = 0L
  private val suppressedKeys = mutableSetOf<Int>()

  fun setLeaderConfig(config: Map<String, Any?>?) {
    leaderConfig = config
    leaderDeadline = 0L
  }

  // Keys reach views only along the focus path, and often nothing is focused, so capture them
  // where the activity's window receives them.
  override fun onAttachedToWindow() {
    super.onAttachedToWindow()
    installKeyCapture()
  }

  override fun onDetachedFromWindow() {
    keyCapture?.let { capture ->
      capture.detach()
      val window = appContext.currentActivity?.window
      if (window?.callback === capture) window.callback = capture.base
    }
    keyCapture = null
    super.onDetachedFromWindow()
  }

  // The activity can still be unknown at attach, and other code may swap the window callback, so
  // this runs again whenever the window gains focus.
  private fun installKeyCapture() {
    val window = appContext.currentActivity?.window
    val current = window?.callback
    if (window == null || current == null || current === keyCapture) return
    keyCapture?.detach()
    keyCapture = KeyCaptureCallback(current, ::handleKeyEvent).also { window.callback = it }
  }

  private fun handleKeyEvent(event: KeyEvent): Boolean {
    jumpModifier.onKeyEvent(event)
    if (event.action == KeyEvent.ACTION_UP) return suppressedKeys.remove(event.keyCode)
    if (event.action != KeyEvent.ACTION_DOWN) return false
    if (event.repeatCount > 0 && suppressedKeys.contains(event.keyCode)) return true
    val config = leaderConfig
    if (config != null && matches(event, config["trigger"] as? Map<*, *>)) {
      leaderDeadline = SystemClock.uptimeMillis() + 2000L
      suppressedKeys.add(event.keyCode)
      return true
    }
    if (leaderDeadline > SystemClock.uptimeMillis() && !KeyEvent.isModifierKey(event.keyCode)) {
      leaderDeadline = 0L
      if (event.keyCode == KeyEvent.KEYCODE_ESCAPE) {
        suppressedKeys.add(event.keyCode)
        return true
      }
      val binding = (config?.get("bindings") as? List<*>)?.filterIsInstance<Map<*, *>>()
        ?.firstOrNull { matches(event, it) && enabledCommands.contains(it["command"]) }
      val command = binding?.get("command") as? String
      if (command != null) {
        suppressedKeys.add(event.keyCode)
        onCommand(mapOf("command" to command))
        return true
      }
    }
    val command = commandFor(event)?.takeIf { enabledCommands.contains(it) }
    if (command == null) {
      suppressedKeys.remove(event.keyCode)
      return false
    }
    suppressedKeys.add(event.keyCode)
    onCommand(mapOf("command" to command))
    return true
  }

  private fun matches(event: KeyEvent, shortcut: Map<*, *>?): Boolean {
    if (shortcut == null) return false
    val key = when (event.keyCode) {
      KeyEvent.KEYCODE_ESCAPE -> "escape"
      KeyEvent.KEYCODE_ENTER -> "enter"
      KeyEvent.KEYCODE_TAB -> "tab"
      KeyEvent.KEYCODE_DEL -> "backspace"
      KeyEvent.KEYCODE_DPAD_UP -> "arrowup"
      KeyEvent.KEYCODE_DPAD_DOWN -> "arrowdown"
      KeyEvent.KEYCODE_DPAD_LEFT -> "arrowleft"
      KeyEvent.KEYCODE_DPAD_RIGHT -> "arrowright"
      else -> event.getUnicodeChar(event.metaState and (KeyEvent.META_CTRL_MASK or KeyEvent.META_META_MASK).inv()).toChar().toString().lowercase()
    }
    val unshiftedKey = event.getUnicodeChar(event.metaState and (KeyEvent.META_CTRL_MASK or KeyEvent.META_META_MASK or KeyEvent.META_SHIFT_MASK).inv()).toChar().toString().lowercase()
    return (key == shortcut["key"] || event.isShiftPressed && unshiftedKey == shortcut["key"]) && event.isCtrlPressed == (shortcut["ctrlKey"] == true) &&
      event.isMetaPressed == (shortcut["metaKey"] == true) && event.isAltPressed == (shortcut["altKey"] == true) &&
      event.isShiftPressed == (shortcut["shiftKey"] == true)
  }

  override fun onWindowFocusChanged(hasWindowFocus: Boolean) {
    super.onWindowFocusChanged(hasWindowFocus)
    if (hasWindowFocus) installKeyCapture()
    // A release while another window has focus never arrives.
    if (!hasWindowFocus) {
      jumpModifier.release()
      leaderDeadline = 0L
    }
  }

  private fun commandFor(event: KeyEvent): String? {
    if (event.action != KeyEvent.ACTION_DOWN || event.repeatCount != 0 || !event.isCtrlPressed) {
      return null
    }
    val shift = event.isShiftPressed
    val alt = event.isAltPressed
    return when {
      shift && !alt -> shiftCommandFor(event.keyCode)
      alt && !shift -> altCommandFor(event.keyCode)
      !shift && !alt -> plainCommandFor(event.keyCode)
      else -> null
    }
  }

  private fun shiftCommandFor(keyCode: Int): String? =
    when (keyCode) {
      KeyEvent.KEYCODE_C -> "copyThreadReference"
      KeyEvent.KEYCODE_H -> "cycleHost"
      else -> null
    }

  private fun altCommandFor(keyCode: Int): String? =
    if (keyCode == KeyEvent.KEYCODE_O) "arrangeThreads" else null

  private fun plainCommandFor(keyCode: Int): String? =
    if (keyCode in KeyEvent.KEYCODE_1..KeyEvent.KEYCODE_9) {
      "thread.jump.${keyCode - KeyEvent.KEYCODE_1 + 1}"
    } else {
      null
    }
}

/**
 * Tracks Ctrl held on its own, for the thread jump hints. [report] returns whether it reported a
 * hold, so a release is only reported after one.
 */
class JumpModifierTracker(private val report: (held: Boolean) -> Boolean) {
  private var reported = false

  fun onKeyEvent(event: KeyEvent) {
    val down = event.action == KeyEvent.ACTION_DOWN
    val ctrlKey = isCtrlKey(event.keyCode)
    val ctrlAlone = isCtrlAlone(event, ctrlKey)
    when {
      down && ctrlKey && ctrlAlone -> {
        if (!reported) reported = report(true)
      }
      // A digit keeps the hints for the next jump; any other key makes this another shortcut.
      down && ctrlAlone && event.keyCode in KeyEvent.KEYCODE_1..KeyEvent.KEYCODE_9 -> {}
      down || ctrlKey -> release()
    }
  }

  private fun isCtrlKey(keyCode: Int) =
    keyCode == KeyEvent.KEYCODE_CTRL_LEFT || keyCode == KeyEvent.KEYCODE_CTRL_RIGHT

  // The Ctrl key's own press may not carry the Ctrl meta state yet.
  private fun isCtrlAlone(event: KeyEvent, ctrlKey: Boolean) =
    (event.isCtrlPressed || ctrlKey) &&
      !event.isShiftPressed &&
      !event.isAltPressed &&
      !event.isMetaPressed

  fun release() {
    if (!reported) return
    reported = false
    report(false)
  }
}

/** Hands each key to [onKey] first, then to the window callback it wraps. */
class KeyCaptureCallback(
  val base: Window.Callback,
  onKey: (KeyEvent) -> Boolean
) : Window.Callback by base {
  private var onKey: ((KeyEvent) -> Boolean)? = onKey

  // Another callback may have wrapped this one, so a detached view stops capturing in place.
  fun detach() {
    onKey = null
  }

  override fun dispatchKeyEvent(event: KeyEvent): Boolean =
    onKey?.invoke(event) == true || base.dispatchKeyEvent(event)
}
