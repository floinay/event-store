import {
  BindingReplica,
  ReplicaLimitError,
  ReplicaFenceError,
  ReplicaSessionExpired,
  ReplicaProtocolError,
} from "./replica.js";
import type { RowChange } from "./replica.js";
import type { ReplicaPosition } from "./storage.js";

export interface ReplicaSubscription {
  readonly id: string;
  readonly replica: BindingReplica;
}
export interface GroupedReplicaRequest {
  readonly subscriptions: readonly {
    readonly id: string;
    readonly scope: string;
    readonly cursor: string;
  }[];
}
export type GroupedReplicaEvent =
  | {
      readonly event: "changes";
      readonly data: {
        readonly subscriptionId: string;
        readonly cursor: string;
        readonly changes: readonly RowChange[];
      };
    }
  | {
      readonly event: "resync" | "denied";
      readonly data: { readonly subscriptionId: string };
    };
export type GroupedReplicaResult =
  | {
      readonly subscriptionId: string;
      readonly kind: "applied";
      readonly position: ReplicaPosition;
      readonly applied: number;
      readonly duplicates: number;
    }
  | {
      readonly subscriptionId: string;
      readonly kind: "resync" | "obsolete" | "denied";
    };

interface ConnectionEntry {
  replica: BindingReplica;
  position: ReplicaPosition;
  resync: boolean;
}

/** One connection owns one immutable membership. Cancel it and open a fresh
 * connection from durable cursors after disconnect, rebind or membership change.
 * Application is responsible for selecting one network owner per binding/tab. */
export class GroupedReplicaConnection {
  readonly request: GroupedReplicaRequest;
  private closed = false;
  private readonly entries: Map<string, ConnectionEntry>;
  private constructor(
    request: GroupedReplicaRequest,
    entries: Map<string, ConnectionEntry>,
  ) {
    this.request = Object.freeze({
      subscriptions: Object.freeze(
        request.subscriptions.map((item) => Object.freeze(item)),
      ),
    });
    this.entries = entries;
  }
  static async open(
    subscriptions: readonly ReplicaSubscription[],
    maxSubscriptions = 64,
  ): Promise<GroupedReplicaConnection> {
    if (
      !Number.isSafeInteger(maxSubscriptions) ||
      maxSubscriptions < 1 ||
      subscriptions.length === 0 ||
      subscriptions.length > maxSubscriptions
    )
      throw new ReplicaLimitError("Invalid grouped replica membership size");
    const entries = new Map<string, ConnectionEntry>();
    const scopes = new Set<string>();
    const request: GroupedReplicaRequest["subscriptions"][number][] = [];
    for (const { id, replica } of subscriptions) {
      if (
        typeof id !== "string" ||
        id.length === 0 ||
        id.length > 256 ||
        entries.has(id) ||
        scopes.has(replica.fence.scope)
      )
        throw new ReplicaProtocolError(
          "Duplicate or invalid subscription identity",
        );
      const status = await replica.status();
      if (!status.active || status.needsSnapshot)
        throw new ReplicaProtocolError(
          "Subscription needs a complete activated snapshot",
        );
      scopes.add(replica.fence.scope);
      entries.set(id, {
        replica,
        position: status.active.position,
        resync: false,
      });
      request.push({
        id,
        scope: replica.fence.scope,
        cursor: status.active.position.cursor,
      });
    }
    return new GroupedReplicaConnection({ subscriptions: request }, entries);
  }
  close(): void {
    this.closed = true;
  }
  async consume(frame: GroupedReplicaEvent): Promise<GroupedReplicaResult> {
    if (this.closed)
      throw new ReplicaProtocolError("Grouped replica connection closed");
    if (!frame || typeof frame.data?.subscriptionId !== "string")
      throw new ReplicaProtocolError("Malformed grouped replica event");
    const subscriptionId = frame.data.subscriptionId;
    const entry = this.entries.get(subscriptionId);
    if (!entry) throw new ReplicaProtocolError("Unexpected subscription ID");
    if (frame.event === "denied") {
      entry.resync = true;
      // Explicit server authorization denial purges the current binding and
      // fences its old handles. Other principal bindings remain untouched.
      try {
        await entry.replica.rebind(entry.replica.fence);
      } catch (error) {
        if (
          error instanceof ReplicaFenceError ||
          error instanceof ReplicaSessionExpired
        )
          return { subscriptionId, kind: "obsolete" };
        throw error;
      }
      return { subscriptionId, kind: "denied" };
    }
    if (entry.resync) return { subscriptionId, kind: "resync" };
    if (frame.event === "resync") {
      const marked = await entry.replica.requireSnapshot(entry.position);
      entry.resync = true;
      return { subscriptionId, kind: marked ? "resync" : "obsolete" };
    }
    if (
      frame.event !== "changes" ||
      !Array.isArray(frame.data.changes) ||
      typeof frame.data.cursor !== "string"
    )
      throw new ReplicaProtocolError("Malformed grouped changes");
    const last = frame.data.changes.at(-1);
    if (frame.data.cursor !== (last?.cursor ?? entry.position.cursor))
      throw new ReplicaProtocolError(
        "Grouped frame cursor does not match changes",
      );
    const result = await entry.replica.applyLiveChanges(frame.data.changes);
    if (result.kind === "resync") entry.resync = true;
    else entry.position = result.position;
    return { subscriptionId, ...result };
  }
}

export class GroupedReplicaHttpError extends Error {
  constructor(readonly status: number) {
    super(`Projection group HTTP ${status}`);
  }
}
export interface GroupedStreamOptions {
  readonly fetch?: typeof globalThis.fetch;
  readonly signal?: AbortSignal;
  readonly maxFrameBytes?: number;
  readonly onResult?: (result: GroupedReplicaResult) => void;
}

/** POST a grouped membership via an application-supplied authenticated fetch.
 * Parses LF/CRLF SSE incrementally, without retaining an unbounded stream.
 * A frame is applied only after its terminating blank line arrives. EOF drops
 * an incomplete frame; the caller reconnects from durable per-binding cursors.
 * We intentionally do not send a global Last-Event-ID. */
export async function consumeGroupedReplicaStream(
  url: string | URL,
  connection: GroupedReplicaConnection,
  options: GroupedStreamOptions = {},
): Promise<void> {
  const limit = options.maxFrameBytes ?? 8 * 1024 * 1024;
  if (!Number.isSafeInteger(limit) || limit < 1)
    throw new RangeError("Invalid grouped frame byte limit");
  const fetcher = options.fetch ?? globalThis.fetch;
  let response: Response;
  try {
    response = await fetcher(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Accept: "text/event-stream",
      },
      body: JSON.stringify(connection.request),
      ...(options.signal ? { signal: options.signal } : {}),
    });
    if (!response.ok) {
      await response.body?.cancel();
      throw new GroupedReplicaHttpError(response.status);
    }
    if (
      !response.body ||
      response.headers
        .get("content-type")
        ?.split(";")[0]
        ?.trim()
        .toLowerCase() !== "text/event-stream"
    ) {
      await response.body?.cancel();
      throw new ReplicaProtocolError("Expected grouped SSE response");
    }
  } catch (error) {
    connection.close();
    throw error;
  }
  const reader = response.body!.getReader(),
    decoder = new TextDecoder("utf-8", { fatal: true }),
    encoder = new TextEncoder();
  let buffer = "",
    event = "",
    data: string[] = [],
    bytes = 0;
  const line = async (raw: string): Promise<void> => {
    const value = raw.endsWith("\r") ? raw.slice(0, -1) : raw;
    if (value === "") {
      if (data.length > 0) {
        if (event !== "changes" && event !== "resync" && event !== "denied")
          throw new ReplicaProtocolError("Unexpected grouped SSE event");
        let payload: unknown;
        try {
          payload = JSON.parse(data.join("\n"));
        } catch {
          throw new ReplicaProtocolError("Malformed grouped SSE JSON");
        }
        const result = await connection.consume({
          event,
          data: payload,
        } as GroupedReplicaEvent);
        options.onResult?.(result);
      }
      event = "";
      data = [];
      bytes = 0;
      return;
    }
    if (value.length > limit)
      throw new ReplicaLimitError("Grouped SSE frame exceeds byte limit");
    bytes += encoder.encode(value).byteLength + 1;
    if (bytes > limit)
      throw new ReplicaLimitError("Grouped SSE frame exceeds byte limit");
    if (value.startsWith(":")) return;
    const separator = value.indexOf(":");
    const field = separator < 0 ? value : value.slice(0, separator);
    let fieldValue = separator < 0 ? "" : value.slice(separator + 1);
    if (fieldValue.startsWith(" ")) fieldValue = fieldValue.slice(1);
    if (field === "event") event = fieldValue;
    if (field === "data") data.push(fieldValue);
  };
  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done) break;
      buffer += decoder.decode(chunk.value, { stream: true });
      let start = 0,
        newline = buffer.indexOf("\n", start);
      while (newline >= 0) {
        await line(buffer.slice(start, newline));
        start = newline + 1;
        newline = buffer.indexOf("\n", start);
      }
      buffer = buffer.slice(start);
      if (encoder.encode(buffer).byteLength + bytes > limit)
        throw new ReplicaLimitError("Grouped SSE frame exceeds byte limit");
    }
    decoder.decode(); // fail on incomplete UTF-8, but never dispatch incomplete SSE frames
  } finally {
    connection.close();
    try {
      await reader.cancel();
    } finally {
      reader.releaseLock();
    }
  }
}
