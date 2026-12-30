import {
  EXTERNAL_TERMINALS,
  ExternalTerminalLaunchError,
  type DesktopTerminalLaunchInput,
  type DesktopTerminalTarget,
  type TerminalEditor,
} from "@t3tools/contracts/externalTerminal";
import * as Schema from "effect/Schema";
import { fetchRemoteEnvironmentDescriptor } from "@t3tools/client-runtime/environment";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { SpawnExecutableResolution } from "@t3tools/shared/shell";
import * as NodeDns from "node:dns";
import * as NodeNet from "node:net";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as HttpClient from "effect/http/HttpClient";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

export class DesktopExternalTerminal extends Context.Service<
  DesktopExternalTerminal,
  {
    readonly isLocalEnvironment: (target: DesktopTerminalTarget) => Effect.Effect<boolean>;
    readonly launch: (
      input: DesktopTerminalLaunchInput,
    ) => Effect.Effect<boolean, ExternalTerminalLaunchError>;
  }
>()("@t3tools/desktop/shell/DesktopExternalTerminal") {}

class TerminalAddressError extends Schema.TaggedError<TerminalAddressError>()(
  "TerminalAddressError",
  { cause: Schema.Defect() },
) {}

const normalizeAddress = (address: string) => address.replace(/^::ffff:/, "");

// mosh exits 0 after any session it established, so a failure means it is missing on either side or
// its UDP ports are blocked. ssh exits 255 on its own failures; without the pause the window closes
// before the error is read.
const REMOTE_SHELL_SCRIPT =
  'if command -v mosh >/dev/null && mosh -- "$1" sh -c "$2"; then exit; fi; ssh -t -- "$1" "$2"; if [ $? -eq 255 ]; then printf "Press Enter to close. "; read -r _; fi';

const editorCommand = (editor: TerminalEditor) =>
  `if command -v ${editor} >/dev/null; then exec ${editor} .; fi; echo "${editor} is not installed on this machine."; exec "$SHELL" -l`;

const remoteShellCommand = (
  { host, username }: NonNullable<DesktopTerminalLaunchInput["ssh"]>,
  cwd: string,
  editor: TerminalEditor | undefined,
): ReadonlyArray<string> => [
  "sh",
  "-c",
  REMOTE_SHELL_SCRIPT,
  "sh",
  username === undefined ? host : `${username}@${host}`,
  `cd '${cwd.replaceAll("'", `'\\''`)}' || exit 1; ${editor ? editorCommand(editor) : 'exec "$SHELL" -l'}`,
];

/** @public */
export const make = Effect.gen(function* () {
  const httpClient = yield* HttpClient.HttpClient;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  // A local address alone can belong to a different server after a port or
  // network change. Confirm the environment id before using its workspace path.
  const isLocalEnvironment = Effect.fn("desktop.externalTerminal.isLocalEnvironment")(
    function* (target: DesktopTerminalTarget) {
      if (target.candidateUrls.length === 0) return false;
      const readAddresses = yield* HostProcess.Addresses;
      const addresses = new Set([...(yield* readAddresses)].map(normalizeAddress));
      return yield* Effect.raceAll(
        [...new Set(target.candidateUrls)].map((candidateUrl) =>
          Effect.gen(function* () {
            const url = yield* Effect.try({
              try: () => new URL(candidateUrl),
              catch: (cause) => new TerminalAddressError({ cause }),
            });
            if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) {
              return false;
            }
            const hostname = url.hostname.replace(/^\[|\]$/g, "");
            const resolved = NodeNet.isIP(hostname)
              ? [hostname]
              : yield* Effect.tryPromise({
                  try: () => NodeDns.promises.lookup(hostname, { all: true }),
                  catch: (cause) => new TerminalAddressError({ cause }),
                }).pipe(Effect.map((entries) => entries.map((entry) => entry.address)));
            if (
              resolved.length === 0 ||
              !resolved.every((address) => addresses.has(normalizeAddress(address)))
            )
              return false;
            const descriptor = yield* fetchRemoteEnvironmentDescriptor({
              httpBaseUrl: url.origin,
              timeoutMs: 1_000,
            }).pipe(Effect.provideService(HttpClient.HttpClient, httpClient));
            return descriptor.environmentId === target.environmentId;
          }).pipe(
            Effect.orElseSucceed(() => false),
            Effect.flatMap((local) => (local ? Effect.succeed(true) : Effect.fail(false))),
          ),
        ),
      ).pipe(Effect.orElseSucceed(() => false));
    },
    (effect) =>
      effect.pipe(Effect.timeoutOption("2 seconds"), Effect.map(Option.getOrElse(() => false))),
  );

  const launch = Effect.fn("desktop.externalTerminal.launch")(function* (
    input: DesktopTerminalLaunchInput,
  ) {
    const isLocal = yield* isLocalEnvironment(input);
    if (!isLocal && input.ssh === undefined) return false;
    const platform = yield* HostProcess.Platform;
    if (platform !== "linux" && platform !== "darwin") {
      return yield* new ExternalTerminalLaunchError({ ...input, reason: "unsupported-platform" });
    }
    const env = yield* HostProcess.Environment;
    const hasWayland = Boolean(env.WAYLAND_DISPLAY?.trim());
    if (platform === "linux" && !hasWayland && !env.DISPLAY?.trim()) {
      return yield* new ExternalTerminalLaunchError({ ...input, reason: "display-unavailable" });
    }
    if (isLocal) {
      const info = yield* fileSystem
        .stat(input.cwd)
        .pipe(
          Effect.mapError(
            (cause) =>
              new ExternalTerminalLaunchError({ ...input, reason: "invalid-directory", cause }),
          ),
        );
      if (!path.isAbsolute(input.cwd) || info.type !== "Directory") {
        return yield* new ExternalTerminalLaunchError({ ...input, reason: "invalid-directory" });
      }
    }

    // The chosen terminal may not run in this session (foot under X11), so the others follow it.
    const candidates = EXTERNAL_TERMINALS.filter((candidate) =>
      platform === "darwin"
        ? candidate.id === "kitty" || candidate.id === "alacritty"
        : hasWayland || candidate.id !== "foot",
    ).toSorted(
      (left, right) => Number(right.id === input.terminal) - Number(left.id === input.terminal),
    );
    const resolveExecutable = yield* SpawnExecutableResolution;
    const resolved = yield* Effect.promise(async () => {
      for (const { command, directoryFlag, label } of candidates) {
        const executable =
          (await resolveExecutable(command, platform, env)) ??
          (platform === "darwin"
            ? await resolveExecutable(
                `/Applications/${label}.app/Contents/MacOS/${command}`,
                platform,
                env,
              )
            : undefined);
        if (executable !== undefined) return { executable, directoryFlag };
      }
    });
    if (resolved === undefined) {
      return yield* new ExternalTerminalLaunchError({ ...input, reason: "command-not-found" });
    }
    const { executable, directoryFlag } = resolved;
    const args =
      !isLocal && input.ssh !== undefined
        ? ["-e", ...remoteShellCommand(input.ssh, input.cwd, input.editor)]
        : [
            ...(directoryFlag === null ? [] : [directoryFlag, input.cwd]),
            ...(input.editor ? ["-e", "sh", "-c", editorCommand(input.editor)] : []),
          ];
    yield* spawner
      .spawn(
        ChildProcess.make(executable, args, {
          ...(isLocal ? { cwd: input.cwd } : {}),
          env,
          extendEnv: false,
          detached: true,
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
        }),
      )
      .pipe(
        Effect.flatMap((handle) => handle.unref),
        Effect.asVoid,
        Effect.scoped,
        Effect.mapError(
          (cause) => new ExternalTerminalLaunchError({ ...input, reason: "spawn-failed", cause }),
        ),
      );
    return true;
  });

  return DesktopExternalTerminal.of({ isLocalEnvironment, launch });
});

export const layer = Layer.effect(DesktopExternalTerminal, make);
