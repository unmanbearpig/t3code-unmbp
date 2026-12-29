import * as Schema from "effect/Schema";
import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const EXTERNAL_TERMINALS = [
  { id: "foot", label: "foot", command: "foot", directoryFlag: "--working-directory" },
  { id: "kitty", label: "kitty", command: "kitty", directoryFlag: "--directory" },
  {
    id: "alacritty",
    label: "Alacritty",
    command: "alacritty",
    directoryFlag: "--working-directory",
  },
  // These have no directory flag; they start in the directory they are spawned in.
  { id: "nsst", label: "nsst", command: "nsst", directoryFlag: null },
  { id: "st", label: "st", command: "st", directoryFlag: null },
  { id: "xterm", label: "xterm", command: "xterm", directoryFlag: null },
] as const;

export const ExternalTerminalId = Schema.Literals(
  EXTERNAL_TERMINALS.map((terminal) => terminal.id),
);
export type ExternalTerminalId = typeof ExternalTerminalId.Type;

export const LaunchTerminalInput = Schema.Struct({
  cwd: TrimmedNonEmptyString,
  terminal: ExternalTerminalId,
});
export type LaunchTerminalInput = typeof LaunchTerminalInput.Type;

export const DesktopTerminalTarget = Schema.Struct({
  environmentId: EnvironmentId,
  candidateUrls: Schema.Array(TrimmedNonEmptyString),
});
export type DesktopTerminalTarget = typeof DesktopTerminalTarget.Type;

const TerminalSshDestination = Schema.Struct({
  host: TrimmedNonEmptyString,
  username: Schema.optionalKey(TrimmedNonEmptyString),
});

export const TerminalEditor = Schema.Literals(["vim", "nvim"]);
export type TerminalEditor = typeof TerminalEditor.Type;

export const DesktopTerminalLaunchInput = Schema.Struct({
  ...DesktopTerminalTarget.fields,
  ...LaunchTerminalInput.fields,
  editor: Schema.optionalKey(TerminalEditor),
  /** Reaches the directory when the environment is on another computer. */
  ssh: Schema.optionalKey(TerminalSshDestination),
});
export type DesktopTerminalLaunchInput = typeof DesktopTerminalLaunchInput.Type;

export const DesktopTerminalLaunchResult = Schema.Struct({
  opened: Schema.Boolean,
  error: Schema.optionalKey(Schema.String),
});
export type DesktopTerminalLaunchResult = typeof DesktopTerminalLaunchResult.Type;

export class ExternalTerminalLaunchError extends Schema.TaggedError<ExternalTerminalLaunchError>()(
  "ExternalTerminalLaunchError",
  {
    ...LaunchTerminalInput.fields,
    editor: Schema.optionalKey(TerminalEditor),
    reason: Schema.Literals([
      "unsupported-platform",
      "display-unavailable",
      "invalid-directory",
      "command-not-found",
      "spawn-failed",
    ]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    switch (this.reason) {
      case "unsupported-platform":
        return `${this.terminal} is not supported on this platform.`;
      case "display-unavailable":
        return `No graphical session is available to open ${this.terminal}.`;
      case "invalid-directory":
        return `Cannot open a terminal because '${this.cwd}' is not a directory.`;
      case "command-not-found":
        return `${this.terminal} is not installed or is not available on PATH.`;
      case "spawn-failed":
        return `Failed to open ${this.terminal} in '${this.cwd}'.`;
    }
  }
}
