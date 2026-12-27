import type { PoolClient } from "pg";
import { z } from "zod";
import type { StoredEvent } from "@event-store/contracts";
import type { ProjectionHandler } from "./index.js";

export type ProjectionPhase = "bootstrap" | "live";

export interface EventRouteIdentity {
  readonly namespace: string;
  readonly aggregateType: string;
  readonly eventName: string;
  readonly schemaVersion: number;
}

export type RoutedEvent<I extends EventRouteIdentity, Payload> = Omit<
  StoredEvent,
  keyof I | "payload"
> &
  I & { readonly payload: Payload };

export interface RouteContext {
  readonly phase: ProjectionPhase;
  readonly signal: AbortSignal;
}

/** The generic route builder below is the only way to construct this token. */
const routeBrand = Symbol("route");
export interface EventRoute {
  readonly [routeBrand]: true;
  readonly identity: EventRouteIdentity;
  readonly execute: (
    client: PoolClient,
    event: StoredEvent,
    context: RouteContext,
  ) => Promise<void>;
}

export class UnsupportedProjectionEventVersion extends Error {
  readonly code = "unsupported_projection_event_version";
}

function identityKey(
  identity: Omit<EventRouteIdentity, "schemaVersion">,
): string {
  return JSON.stringify([
    identity.namespace,
    identity.aggregateType,
    identity.eventName,
  ]);
}

/** Register a typed, strict payload parser and handler for one exact identity. */
export function defineEventRoute<
  const I extends EventRouteIdentity,
  S extends z.ZodObject,
>(
  identity: I,
  payload: S,
  handler: (
    client: PoolClient,
    event: RoutedEvent<I, z.output<S>>,
    context: RouteContext,
  ) => Promise<void> | void,
): EventRoute {
  if (
    !/^[a-z][a-z0-9-]{1,62}$/.test(identity.namespace) ||
    !/^[A-Z][A-Za-z0-9]{0,127}$/.test(identity.aggregateType) ||
    !/^[a-z][a-z0-9]*(\.[a-z0-9]+)+$/.test(identity.eventName) ||
    !Number.isSafeInteger(identity.schemaVersion) ||
    identity.schemaVersion < 1
  )
    throw new TypeError("invalid projection event route identity");
  if (
    !(payload instanceof z.ZodObject) ||
    !(payload.def.catchall instanceof z.ZodNever)
  )
    throw new TypeError("event route payload must be a strict Zod object");
  const frozen = Object.freeze({ ...identity });
  return Object.freeze({
    [routeBrand]: true as const,
    identity: frozen,
    async execute(
      client: PoolClient,
      event: StoredEvent,
      context: RouteContext,
    ) {
      if (
        identityKey(event) !== identityKey(frozen) ||
        event.schemaVersion !== frozen.schemaVersion
      )
        throw new TypeError("event does not match its registered identity");
      // The discriminants and payload are established by the exact identity
      // check and strict runtime schema, not a caller type assertion.
      const matched = {
        ...event,
        ...frozen,
        payload: payload.parse(event.payload),
      } as RoutedEvent<I, z.output<S>>;
      context.signal.throwIfAborted();
      await handler(client, matched, context);
    },
  });
}

/** Unowned identities are clean skips; an owned but unknown version is poison. */
export class TypedProjectionDispatcher {
  readonly #routes = new Map<string, Map<number, EventRoute>>();
  readonly #namespaces = new Set<string>();

  constructor(routes: readonly EventRoute[]) {
    if (routes.length === 0)
      throw new Error("register at least one event route");
    for (const route of routes) {
      if (route[routeBrand] !== true)
        throw new TypeError("unregistered route token");
      this.#namespaces.add(route.identity.namespace);
      const key = identityKey(route.identity);
      const versions = this.#routes.get(key) ?? new Map<number, EventRoute>();
      if (versions.has(route.identity.schemaVersion))
        throw new Error("duplicate projection event route");
      versions.set(route.identity.schemaVersion, route);
      this.#routes.set(key, versions);
    }
  }

  owns(
    event: Pick<StoredEvent, "namespace" | "aggregateType" | "eventName">,
  ): boolean {
    return this.#routes.has(identityKey(event));
  }

  /** Direct-source activation proves completeness for exactly one namespace.
   * Refuse a multi-namespace route set rather than claim a complete model. */
  namespaceHandler(
    namespace: string,
    phase: ProjectionPhase = "live",
  ): ProjectionHandler {
    if (this.#namespaces.size !== 1 || !this.#namespaces.has(namespace))
      throw new TypeError(
        "explicit namespace handler requires a single matching route namespace",
      );
    return this.handler(phase);
  }

  handler(phase: ProjectionPhase = "live"): ProjectionHandler {
    return async (client, event, signal) => {
      const owned = this.#routes.get(identityKey(event));
      if (owned === undefined) return;
      const route = owned.get(event.schemaVersion);
      if (route === undefined)
        throw new UnsupportedProjectionEventVersion(
          `unsupported owned event ${identityKey(event)}@${event.schemaVersion}`,
        );
      await route.execute(client, event, { phase, signal });
    };
  }
}
