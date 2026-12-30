/* oxlint-disable t3code/no-untranslated-copy -- [unmbp] fork-only copy has no entries in the upstream translation catalogs. */
import { msg, T, useGT, useMessages, type Msg } from "gt-react-native";
import { ScreenScrollView as ScrollView } from "../../components/ui/ScreenScrollView";
import { useAtomValue } from "@effect/atom-react";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { Platform } from "react-native";
import { TextInput, View } from "react-native";
import { useState } from "react";
import * as Schema from "effect/Schema";
import { LeaderShortcut } from "@t3tools/contracts/settings";
import { parseKeybindingShortcut } from "@t3tools/shared/keybindings";
import { useSafeAreaInsets } from "react-native-safe-area-context";

import { AppText as Text } from "../../components/ui/AppText";
import {
  DEFAULT_COMPOSER_ENTER_BEHAVIOR,
  type ComposerEnterBehavior,
} from "../../lib/composerEnterBehavior";
import { mobilePreferencesAtom, saveMobilePreferences } from "../../state/preferences";
import { useAtomCommand } from "../../state/use-atom-command";
import { ListChoiceRow as SettingsChoiceRow } from "../../components/ui/ListChoiceRow";
import { SettingsScreen } from "./components/SettingsScreen";
import { SettingsSection } from "./components/SettingsSection";

const SEND_MODIFIER = Platform.OS === "android" ? "Ctrl" : "Command";
const isLeaderShortcut = Schema.is(LeaderShortcut);

const ENTER_BEHAVIOR_OPTIONS: ReadonlyArray<{
  readonly behavior: ComposerEnterBehavior;
  readonly label: string;
  readonly description: string | Msg;
}> = [
  {
    behavior: "send",
    label: msg("Send message"),
    description: msg`${{ returnKey: "Return" }} sends the message. ${{ shiftReturn: "Shift-Return" }} inserts a new line.`,
  },
  {
    behavior: "newline",
    label: msg("Insert new line"),
    description: msg`${{ returnKey: "Return" }} inserts a new line. ${{ sendKeys: `${SEND_MODIFIER}-Return` }} sends the message.`,
  },
];

export function SettingsKeyboardRouteScreen() {
  const gt = useGT();
  const m = useMessages();
  const insets = useSafeAreaInsets();
  const preferencesResult = useAtomValue(mobilePreferencesAtom);
  const savePreferences = useAtomCommand(saveMobilePreferences);
  const preferencesReady = AsyncResult.isSuccess(preferencesResult) && !preferencesResult.waiting;
  const selectedBehavior = AsyncResult.isSuccess(preferencesResult)
    ? (preferencesResult.value.composerEnterBehavior ?? DEFAULT_COMPOSER_ENTER_BEHAVIOR)
    : null;

  const storedLeader = AsyncResult.isSuccess(preferencesResult)
    ? preferencesResult.value.leaderShortcut
    : undefined;
  const [leaderDraft, setLeaderDraft] = useState(storedLeader ?? "ctrl+.");
  const [previousStoredLeader, setPreviousStoredLeader] = useState(storedLeader);
  if (storedLeader !== previousStoredLeader) {
    setPreviousStoredLeader(storedLeader);
    setLeaderDraft(storedLeader ?? "ctrl+.");
  }
  const leaderValid = isLeaderShortcut(parseKeybindingShortcut(leaderDraft));

  return (
    <SettingsScreen title={gt`Keyboard`}>
      <ScrollView
        contentInsetAdjustmentBehavior="automatic"
        showsVerticalScrollIndicator={false}
        className="flex-1"
        contentContainerClassName="gap-3 px-5 pt-4"
        contentContainerStyle={{ paddingBottom: Math.max(insets.bottom, 18) + 18 }}
      >
        <SettingsSection title="Leader key">
          <View className="gap-2 px-4 py-3">
            <Text className="text-sm text-foreground-muted">
              Press and release the trigger, then a shortcut. Use n/p for next/previous thread, 1–9
              to jump, k for commands, or Shift+n for a new thread. Escape or two seconds cancels.
            </Text>
            <TextInput
              accessibilityLabel="Leader trigger shortcut"
              value={leaderDraft}
              onChangeText={setLeaderDraft}
              onEndEditing={() => {
                if (leaderValid) savePreferences({ leaderShortcut: leaderDraft });
              }}
              autoCapitalize="none"
              autoCorrect={false}
              editable={preferencesReady}
              className="rounded-lg border border-border px-3 py-2 font-mono text-foreground"
            />
            {!leaderValid ? (
              <Text className="text-sm text-foreground-muted">
                Use a modified shortcut such as ctrl+. or ctrl+space.
              </Text>
            ) : null}
          </View>
          <SettingsChoiceRow
            description="Use leader shortcuts on this device."
            separated={false}
            label="Enabled"
            selected={storedLeader !== null}
            disabled={!preferencesReady || !leaderValid}
            onPress={() => savePreferences({ leaderShortcut: leaderDraft })}
          />
          <SettingsChoiceRow
            description="Pass the trigger through normally."
            label="Disabled"
            selected={storedLeader === null}
            separated
            disabled={!preferencesReady}
            onPress={() => savePreferences({ leaderShortcut: null })}
          />
        </SettingsSection>
        <SettingsSection title={gt`Return key`}>
          {ENTER_BEHAVIOR_OPTIONS.map((option, index) => (
            <SettingsChoiceRow
              key={option.behavior}
              label={m(option.label)}
              description={m(option.description)}
              selected={selectedBehavior === option.behavior}
              separated={index > 0}
              disabled={!preferencesReady}
              onPress={() => {
                void savePreferences({ composerEnterBehavior: option.behavior });
              }}
            />
          ))}
        </SettingsSection>
        <Text className="px-2 text-sm text-foreground-muted">
          <T>Applies to the composer when a hardware keyboard is connected.</T>
        </Text>
      </ScrollView>
    </SettingsScreen>
  );
}
