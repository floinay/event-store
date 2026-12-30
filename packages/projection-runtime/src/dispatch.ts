import type { PoolClient } from "pg";
import { z } from "zod";
import type { StoredEvent, StoredEventSchema } from "@event-store/contracts";
import type { ProjectionHandler } from "./index.js";

export type ProjectionPhase = "bootstrap" | "live";

export interface EventRouteIdentity {
  readonly namespace: string;
  readonly aggregateType: string;
  readonly eventName: string;
  readonly schemaVersion: number;
}

// StoredEvent is deliberately passthrough: its string index signature makes
// Omit<StoredEvent, ...> erase known metadata types. Pick schema-declared keys
// first; preserve unknown extension fields while retaining typed core fields.
export type RoutedEvent<I extends EventRouteIdentity, Payload> = Omit<
  Pick<StoredEvent, keyof typeof StoredEventSchema.shape>,
  keyof I | "payload"
> &
  I & { readonly payload: Payload } & Readonly<Record<string, unknown>>;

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

const descriptorBrand = Symbol("event-descriptor");

/** A reusable event contract carries literal identity and inferred payload type. */
export interface EventDescriptor<
  I extends EventRouteIdentity = EventRouteIdentity,
  S extends z.ZodObject = z.ZodObject,
> {
  readonly [descriptorBrand]: true;
  readonly identity: I;
  readonly payloadSchema: S;
}

export type EventOf<D extends EventDescriptor> =
  D extends EventDescriptor<infer I, infer S>
    ? RoutedEvent<I, z.output<S>>
    : never;

type TypedHandler<E> = (
  client: PoolClient,
  event: E,
  context: RouteContext,
) => Promise<void> | void;

/** Declared once; attach different handlers without repeating identity/schema. */
export function defineEventDescriptor<
  const I extends EventRouteIdentity,
  S extends z.ZodObject,
>(identity: I, payloadSchema: S): EventDescriptor<I, S> {
  if (
    !/^[a-z][a-z0-9-]{1,62}$/.test(identity.namespace) ||
    !/^[A-Z][A-Za-z0-9]{0,127}$/.test(identity.aggregateType) ||
    !/^[a-z][a-z0-9]*(\.[a-z0-9]+)+$/.test(identity.eventName) ||
    !Number.isSafeInteger(identity.schemaVersion) ||
    identity.schemaVersion < 1
  )
    throw new TypeError("invalid projection event route identity");
  if (
    !(payloadSchema instanceof z.ZodObject) ||
    !(payloadSchema.def.catchall instanceof z.ZodNever)
  )
    throw new TypeError("event route payload must be a strict Zod object");
  return Object.freeze({
    [descriptorBrand]: true as const,
    identity: Object.freeze({ ...identity }),
    payloadSchema,
  });
}

function assertDescriptor(descriptor: EventDescriptor): void {
  if (descriptor[descriptorBrand] !== true)
    throw new TypeError("unregistered event descriptor");
}

/** Bind exactly one reusable descriptor to a typed handler. */
export function onProjectionEvent<const D extends EventDescriptor>(
  descriptor: D,
  handler: TypedHandler<EventOf<D>>,
): EventRoute {
  assertDescriptor(descriptor);
  const { identity, payloadSchema } = descriptor;
  return Object.freeze({
    [routeBrand]: true as const,
    identity,
    async execute(
      client: PoolClient,
      event: StoredEvent,
      context: RouteContext,
    ) {
      if (
        identityKey(event) !== identityKey(identity) ||
        event.schemaVersion !== identity.schemaVersion
      )
        throw new TypeError("event does not match its registered identity");
      // Runtime exact identity check and strict schema establish this descriptor's
      // event type. Parsing stays inside the caller's transaction.
      const matched = {
        ...event,
        ...identity,
        payload: payloadSchema.parse(event.payload),
      } as unknown as EventOf<D>;
      context.signal.throwIfAborted();
      await handler(client, matched, context);
    },
  });
}

/** One handler receives a discriminated union of a nonempty descriptor tuple.
 * Every returned route still validates its own exact identity and payload. */
export function onProjectionEvents<
  const D extends readonly [EventDescriptor, ...EventDescriptor[]],
>(
  descriptors: D,
  handler: TypedHandler<EventOf<D[number]>>,
): readonly EventRoute[] {
  if (descriptors.length === 0)
    throw new TypeError("register at least one event descriptor");
  return Object.freeze(
    descriptors.map((descriptor: D[number]) =>
      onProjectionEvent<D[number]>(descriptor, handler),
    ),
  );
}

/** Register a typed, strict payload parser and handler for one exact identity. */
export function defineEventRoute<
  const I extends EventRouteIdentity,
  S extends z.ZodObject,
>(
  identity: I,
  payload: S,
  handler: TypedHandler<RoutedEvent<I, z.output<S>>>,
): EventRoute {
  return onProjectionEvent(defineEventDescriptor(identity, payload), handler);
}

/** Unowned identities are clean skips; an owned but unknown version is poison. */
export class TypedProjectionDispatcher {
  readonly #routes = new Map<string, Map<number, EventRoute>>();
  readonly #namespaces = new Set<string>();

  constructor(registrations: readonly (EventRoute | readonly EventRoute[])[]) {
    const routes = registrations.flat();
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
