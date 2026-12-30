import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { isStorageFullError } from "../storageFull.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";

type SecretStore = ServerSecretStore.ServerSecretStore["Service"];

/** Outlasts every proof's time check, which rejects a later replay by itself. */
const MEMORY_MARKER_MAX_AGE_MS = Duration.toMillis(Duration.hours(1));

const memoryMarkers = new WeakMap<SecretStore, Map<string, number>>();

const memoryMarkersFor = (secrets: SecretStore) => {
  const existing = memoryMarkers.get(secrets);
  if (existing) return existing;
  const created = new Map<string, number>();
  memoryMarkers.set(secrets, created);
  return created;
};

/**
 * Records a single-use proof; false when it was already used. A full disk must not lock every
 * device out, so its markers stay in memory, where a server restart forgets them.
 */
export const recordReplayMarker = Effect.fn("replayMarkers.record")(function* (
  secrets: SecretStore,
  name: string,
  value: Uint8Array,
) {
  const inMemory = memoryMarkersFor(secrets);
  return yield* secrets.create(name, value).pipe(
    // Space can return between two uses of one proof, so a new file alone does not prove first use.
    Effect.map(() => !inMemory.has(name)),
    Effect.catchIf(ServerSecretStore.isSecretStoreError, (error) =>
      Effect.gen(function* () {
        if (ServerSecretStore.isSecretAlreadyExistsError(error)) return false;
        if (!isStorageFullError(error)) return yield* error;
        const now = yield* Clock.currentTimeMillis;
        for (const [marker, recordedAt] of inMemory) {
          if (now - recordedAt > MEMORY_MARKER_MAX_AGE_MS) inMemory.delete(marker);
        }
        if (inMemory.has(name)) return false;
        if (inMemory.size === 0) {
          yield* Effect.logWarning("Disk is full; keeping used sign-in proofs in memory", {
            cause: error,
          });
          // Another fiber may have recorded this proof while the warning was written.
          if (inMemory.has(name)) return false;
        }
        inMemory.set(name, now);
        return Option.isNone(yield* secrets.get(name));
      }),
    ),
  );
});
