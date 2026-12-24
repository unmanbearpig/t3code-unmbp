import type { ReconnectComparisonRecord } from "@t3tools/contracts/reconnectComparison";
import { WS_METHODS } from "@t3tools/contracts/rpc";
import type { RpcSession } from "./session.ts";

export const recordReconnectComparison = (
  session: Pick<RpcSession, "client">,
  records: ReadonlyArray<ReconnectComparisonRecord>,
) => session.client[WS_METHODS.serverRecordReconnectComparison]({ records });
