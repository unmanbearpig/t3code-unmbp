import { requireOptionalNativeModule } from "expo";
import { AppState, Platform } from "react-native";
import { markAppState, startTrafficTrace } from "./traffic-trace";

if (Platform.OS === "android") {
  const clock =
    requireOptionalNativeModule<Parameters<typeof startTrafficTrace>[0]>("T3TrafficTrace");
  if (clock) {
    startTrafficTrace(clock);
    markAppState(AppState.currentState ?? "unknown");
    AppState.addEventListener("change", markAppState);
  }
}
