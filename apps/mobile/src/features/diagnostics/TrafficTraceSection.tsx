import { useGT } from "gt-react-native";
import { useState } from "react";
import { ListActionRow } from "../../components/ui/ListActionRow";
import { beginForegroundHandoff } from "../../lib/foreground-handoff";
import { SettingsSection } from "../settings/components/SettingsSection";
import { clearTrafficTrace, connectionReport, traffic } from "./traffic-trace";

async function traceFile() {
  const { File, Paths } = await import("expo-file-system");
  return new File(Paths.cache, "t3-network-trace.json");
}

export function TrafficTraceSection() {
  const gt = useGT();
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  if (!traffic) return null;

  const share = async () => {
    setBusy(true);
    setFailed(false);
    try {
      const report = await connectionReport();
      const file = await traceFile();
      file.create({ overwrite: true });
      await file.write(JSON.stringify(report));
      const { shareAsync } = await import("expo-sharing");
      const end = beginForegroundHandoff();
      try {
        await shareAsync(file.uri, { mimeType: "application/json" });
      } finally {
        end();
      }
    } catch {
      setFailed(true);
    } finally {
      setBusy(false);
    }
  };
  return (
    <SettingsSection title={gt`Network trace`}>
      <ListActionRow
        icon="square.and.arrow.up"
        label={gt`Share`}
        loading={busy}
        problem={failed ? gt`Could not open the share sheet. Try again.` : undefined}
        onPress={() => void share()}
      />
      <ListActionRow
        icon="trash"
        label={gt`Clear`}
        disabled={busy}
        onPress={() => {
          clearTrafficTrace();
          setFailed(false);
          void traceFile()
            .then((file) => {
              if (file.exists) file.delete();
            })
            .catch(() => setFailed(true));
        }}
      />
    </SettingsSection>
  );
}
