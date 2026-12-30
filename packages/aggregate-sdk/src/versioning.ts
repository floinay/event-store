import {
  assertNoDirectPii,
  canonicalJson,
  EventDraftSchema,
  StoredEventSchema,
  UuidV7,
  type EventDraft,
  type StoredEvent,
} from "@event-store/contracts";
import {
  reconstruct,
  type AggregateDefinition,
  type LoadedAggregate,
} from "./index.js";

/** Domain content is plain, losslessly JSON-serializable data. */
export type ImmutableContent<T> = T extends object
  ? { readonly [K in keyof T]: ImmutableContent<T[K]> }
  : T;

export interface VersionedStream {
  readonly namespace: string;
  readonly aggregateType: string;
  readonly aggregateId: string;
}

export interface DraftToken {
  /** Monotonic within this aggregate, never reused after close. */
  readonly id: number;
  /** Revision of the saved draft, not the Event Store stream revision. */
  readonly revision: number;
}

export interface SavedDraft<T> extends DraftToken {
  readonly baseVersion: number | null;
  readonly content: ImmutableContent<T>;
}

export interface PublishedRevision<T> {
  readonly version: number;
  readonly baseVersion: number | null;
  readonly content: ImmutableContent<T>;
}

export interface VersionedState<T> {
  readonly draftSequence: number;
  readonly draft: SavedDraft<T> | null;
  readonly history: readonly PublishedRevision<T>[];
}

export type VersioningCommand<T> =
  | {
      readonly type: "open-draft";
      readonly source:
        | { readonly kind: "initial"; readonly content: T }
        | { readonly kind: "published"; readonly version: number };
    }
  | {
      readonly type: "save-draft";
      readonly token: DraftToken;
      readonly content: T;
    }
  | { readonly type: "publish-draft"; readonly token: DraftToken }
  | { readonly type: "discard-draft"; readonly token: DraftToken };

export type VersioningEvent<T> =
  | {
      readonly type: "versioning.draft.opened";
      readonly draftId: number;
      readonly baseVersion: number | null;
      readonly content: ImmutableContent<T>;
    }
  | {
      readonly type: "versioning.draft.saved";
      readonly draftId: number;
      readonly draftRevision: number;
      readonly content: ImmutableContent<T>;
    }
  | {
      readonly type: "versioning.draft.published";
      readonly draftId: number;
      readonly draftRevision: number;
      readonly publishedVersion: number;
    }
  | {
      readonly type: "versioning.draft.discarded";
      readonly draftId: number;
      readonly draftRevision: number;
    };

export interface LoadedVersionedAggregate<T>
  extends LoadedAggregate<VersionedState<T>> {
  readonly stream: VersionedStream;
}

/** Structurally compatible with PostgresEventStore.append; the caller supplies
 * request ID, context and service identity, retaining ownership of retries. */
export type PreparedVersioningCommand =
  | { readonly kind: "noop"; readonly observedRevision: bigint }
  | {
      readonly kind: "append";
      readonly stream: VersionedStream;
      readonly expectedRevision:
        | { readonly kind: "no_stream" }
        | { readonly kind: "exact"; readonly revision: bigint };
      readonly events: readonly EventDraft[];
    };

export class VersioningError extends Error {
  constructor(
    readonly code: string,
    message: string,
  ) {
    super(message);
    this.name = "VersioningError";
  }
}

function reject(code: string, message: string): never {
  throw new VersioningError(code, message);
}

function safeInteger(value: unknown, minimum: number, label: string): number {
  if (
    typeof value !== "number" ||
    !Number.isSafeInteger(value) ||
    value < minimum
  )
    return reject(
      "invalid_versioning_value",
      `${label} must be a safe integer >= ${minimum}`,
    );
  return value;
}

function next(value: number): number {
  return safeInteger(value + 1, 1, "next revision");
}

/** canonicalJson is intentionally general; rule out values it could silently
 * lose (Date, custom prototype, accessors, sparse arrays, symbols, cycles). */
function assertPlainJson(value: unknown, ancestors = new Set<object>()): void {
  if (value === null || typeof value === "string" || typeof value === "boolean")
    return;
  if (typeof value === "number") {
    if (!Number.isFinite(value))
      throw new TypeError("content must contain finite JSON numbers");
    return;
  }
  if (typeof value !== "object" || ancestors.has(value))
    throw new TypeError("content must be acyclic plain JSON");
  ancestors.add(value);
  if (Array.isArray(value)) {
    if (
      Object.getPrototypeOf(value) !== Array.prototype ||
      Reflect.ownKeys(value).length !== value.length + 1
    )
      throw new TypeError(
        "content arrays must be dense and contain only indices",
      );
    for (let index = 0; index < value.length; index++) {
      const descriptor = Object.getOwnPropertyDescriptor(value, String(index));
      if (!descriptor?.enumerable || !("value" in descriptor))
        throw new TypeError("content arrays must be dense data arrays");
      assertPlainJson(descriptor.value, ancestors);
    }
  } else {
    const prototype: unknown = Object.getPrototypeOf(value);
    if (prototype !== Object.prototype && prototype !== null)
      throw new TypeError("content objects must have a plain JSON prototype");
    for (const key of Reflect.ownKeys(value)) {
      const descriptor = Object.getOwnPropertyDescriptor(value, key);
      if (
        typeof key !== "string" ||
        !descriptor?.enumerable ||
        !("value" in descriptor)
      )
        throw new TypeError(
          "content objects must have only enumerable string data properties",
        );
      assertPlainJson(descriptor.value, ancestors);
    }
  }
  ancestors.delete(value);
}

function deepFreeze(value: unknown): void {
  if (value !== null && typeof value === "object") {
    for (const child of Object.values(value)) deepFreeze(child);
    Object.freeze(value);
  }
}

function copyContent<T>(
  value: unknown,
  parse: (input: unknown) => T,
): ImmutableContent<T> {
  assertPlainJson(value);
  assertNoDirectPii(value);
  const serialized = canonicalJson(value);
  const validated = parse(JSON.parse(serialized) as unknown);
  assertPlainJson(validated);
  // Validation must not silently strip or transform event content. A stable
  // event schema/upcaster belongs at the domain boundary, not in this reducer.
  if (canonicalJson(validated) !== serialized)
    throw new TypeError("content validator must preserve the JSON value");
  const immutable: unknown = JSON.parse(serialized);
  deepFreeze(immutable);
  return immutable as ImmutableContent<T>;
}

function fields(value: object, keys: readonly string[]): void {
  const actual = Reflect.ownKeys(value);
  if (
    actual.length !== keys.length ||
    actual.some((key) => typeof key !== "string" || !keys.includes(key))
  )
    reject(
      "invalid_versioning_payload",
      "unexpected or missing versioning fields",
    );
}

function checkedToken<T>(
  state: VersionedState<T>,
  token: DraftToken,
): SavedDraft<T> {
  fields(token, ["id", "revision"]);
  const id = safeInteger(token.id, 1, "draft id");
  const revision = safeInteger(token.revision, 0, "draft revision");
  if (
    state.draft === null ||
    state.draft.id !== id ||
    state.draft.revision !== revision
  )
    return reject(
      "stale_draft",
      "draft no longer exists or its saved revision changed",
    );
  return state.draft;
}

export function getPublishedRevision<T>(
  state: VersionedState<T>,
  version: number,
): PublishedRevision<T> | undefined {
  return state.history[safeInteger(version, 1, "published version") - 1];
}

export function latestPublishedRevision<T>(
  state: VersionedState<T>,
): PublishedRevision<T> | undefined {
  return state.history.at(-1);
}

/** Create a stream-bound aggregate definition. A domain supplies only the
 * non-mutating validation function for its JSON payload. The fixed lifecycle
 * events are schema-version 1; changing content contracts requires explicit
 * compatibility or a domain upcaster before reconstructing. */
export function createVersionedAggregate<T>(
  identity: VersionedStream,
  parseContent: (value: unknown) => T,
) {
  if (
    !/^[a-z][a-z0-9-]{1,62}$/.test(identity.namespace) ||
    !/^[A-Z][A-Za-z0-9]{0,127}$/.test(identity.aggregateType)
  )
    throw new TypeError("invalid versioned stream namespace or aggregate type");
  UuidV7.parse(identity.aggregateId);
  const stream = Object.freeze({
    namespace: identity.namespace,
    aggregateType: identity.aggregateType,
    aggregateId: identity.aggregateId,
  });
  const initial: VersionedState<T> = Object.freeze({
    draftSequence: 0,
    draft: null,
    history: Object.freeze([]),
  });
  const content = (value: unknown): ImmutableContent<T> =>
    copyContent(value, parseContent);
  const equalContent = (a: unknown, b: unknown): boolean =>
    canonicalJson(a) === canonicalJson(b);
  const sameStream = (other: VersionedStream): boolean =>
    other.namespace === stream.namespace &&
    other.aggregateType === stream.aggregateType &&
    other.aggregateId === stream.aggregateId;
  const publication = (
    state: VersionedState<T>,
    version: number,
  ): PublishedRevision<T> =>
    getPublishedRevision(state, version) ??
    reject(
      "unknown_publication",
      `published version ${version} does not exist`,
    );

  function evolve(
    state: VersionedState<T>,
    event: VersioningEvent<T>,
  ): VersionedState<T> {
    switch (event.type) {
      case "versioning.draft.opened": {
        if (state.draft !== null || event.draftId !== next(state.draftSequence))
          return reject(
            "invalid_draft_transition",
            "draft is open or draft ID is not the next sequence",
          );
        const value = content(event.content);
        if (event.baseVersion === null) {
          if (state.history.length !== 0)
            return reject(
              "invalid_draft_transition",
              "initial draft cannot replace published history",
            );
        } else if (
          !equalContent(value, publication(state, event.baseVersion).content)
        ) {
          return reject(
            "invalid_draft_transition",
            "draft opening must copy its published base",
          );
        }
        const draft = Object.freeze({
          id: event.draftId,
          revision: 0,
          baseVersion: event.baseVersion,
          content: value,
        });
        return Object.freeze({ ...state, draftSequence: draft.id, draft });
      }
      case "versioning.draft.saved": {
        if (
          state.draft === null ||
          event.draftId !== state.draft.id ||
          event.draftRevision !== next(state.draft.revision)
        )
          return reject(
            "invalid_draft_transition",
            "saved draft must advance its revision exactly once",
          );
        const value = content(event.content);
        if (equalContent(value, state.draft.content))
          return reject(
            "invalid_draft_transition",
            "saved draft event cannot be a no-op",
          );
        return Object.freeze({
          ...state,
          draft: Object.freeze({
            ...state.draft,
            revision: event.draftRevision,
            content: value,
          }),
        });
      }
      case "versioning.draft.published": {
        const draft = checkedToken(state, {
          id: event.draftId,
          revision: event.draftRevision,
        });
        if (
          event.publishedVersion !== next(state.history.length) ||
          (state.history.length > 0 &&
            equalContent(draft.content, state.history.at(-1)!.content))
        )
          return reject(
            "invalid_publication_transition",
            "publication must advance its version with changed saved content",
          );
        const published: PublishedRevision<T> = Object.freeze({
          version: event.publishedVersion,
          baseVersion: draft.baseVersion,
          content: draft.content,
        });
        return Object.freeze({
          ...state,
          history: Object.freeze([...state.history, published]),
          draft: null,
        });
      }
      case "versioning.draft.discarded":
        checkedToken(state, {
          id: event.draftId,
          revision: event.draftRevision,
        });
        return Object.freeze({ ...state, draft: null });
      default:
        return reject("invalid_versioning_event", "unknown versioning event");
    }
  }

  function decide(
    state: VersionedState<T>,
    command: VersioningCommand<T>,
  ): readonly VersioningEvent<T>[] {
    switch (command.type) {
      case "open-draft": {
        fields(command, ["type", "source"]);
        if (state.draft !== null)
          return reject(
            "draft_already_open",
            "discard or publish the current draft before opening another",
          );
        const source = command.source;
        fields(
          source,
          source.kind === "initial" ? ["kind", "content"] : ["kind", "version"],
        );
        if (source.kind === "initial" && state.history.length > 0)
          return reject(
            "invalid_draft_source",
            "a published aggregate must open from an existing publication",
          );
        if (source.kind !== "initial" && source.kind !== "published")
          return reject("invalid_draft_source", "unknown draft source");
        const baseVersion = source.kind === "published" ? source.version : null;
        const value =
          source.kind === "published"
            ? publication(state, source.version).content
            : content(source.content);
        return Object.freeze([
          Object.freeze({
            type: "versioning.draft.opened",
            draftId: next(state.draftSequence),
            baseVersion,
            content: value,
          } as const),
        ]);
      }
      case "save-draft": {
        fields(command, ["type", "token", "content"]);
        const draft = checkedToken(state, command.token);
        const value = content(command.content);
        if (equalContent(value, draft.content)) return [];
        return Object.freeze([
          Object.freeze({
            type: "versioning.draft.saved",
            draftId: draft.id,
            draftRevision: next(draft.revision),
            content: value,
          } as const),
        ]);
      }
      case "publish-draft": {
        fields(command, ["type", "token"]); // never implicitly save uncommitted content
        const draft = checkedToken(state, command.token);
        if (
          state.history.length > 0 &&
          equalContent(draft.content, state.history.at(-1)!.content)
        )
          return [];
        return Object.freeze([
          Object.freeze({
            type: "versioning.draft.published",
            draftId: draft.id,
            draftRevision: draft.revision,
            publishedVersion: next(state.history.length),
          } as const),
        ]);
      }
      case "discard-draft": {
        fields(command, ["type", "token"]);
        const draft = checkedToken(state, command.token);
        return Object.freeze([
          Object.freeze({
            type: "versioning.draft.discarded",
            draftId: draft.id,
            draftRevision: draft.revision,
          } as const),
        ]);
      }
      default:
        return reject(
          "invalid_versioning_command",
          "unknown versioning command",
        );
    }
  }

  function decode(raw: StoredEvent): VersioningEvent<T> {
    const event = StoredEventSchema.parse(raw);
    if (!sameStream(event))
      return reject(
        "wrong_stream",
        "stored event belongs to another aggregate stream",
      );
    if (event.schemaVersion !== 1)
      return reject(
        "unsupported_versioning_schema",
        "unsupported versioning event schema",
      );
    const payload = event.payload;
    const draftId = safeInteger(payload.draftId, 1, "draft id");
    switch (event.eventName) {
      case "versioning.draft.opened":
        fields(payload, ["draftId", "baseVersion", "content"]);
        return {
          type: event.eventName,
          draftId,
          baseVersion:
            payload.baseVersion === null
              ? null
              : safeInteger(payload.baseVersion, 1, "base version"),
          content: content(payload.content),
        };
      case "versioning.draft.saved":
        fields(payload, ["draftId", "draftRevision", "content"]);
        return {
          type: event.eventName,
          draftId,
          draftRevision: safeInteger(
            payload.draftRevision,
            1,
            "draft revision",
          ),
          content: content(payload.content),
        };
      case "versioning.draft.published":
        fields(payload, ["draftId", "draftRevision", "publishedVersion"]);
        return {
          type: event.eventName,
          draftId,
          draftRevision: safeInteger(
            payload.draftRevision,
            0,
            "draft revision",
          ),
          publishedVersion: safeInteger(
            payload.publishedVersion,
            1,
            "published version",
          ),
        };
      case "versioning.draft.discarded":
        fields(payload, ["draftId", "draftRevision"]);
        return {
          type: event.eventName,
          draftId,
          draftRevision: safeInteger(
            payload.draftRevision,
            0,
            "draft revision",
          ),
        };
      default:
        return reject(
          "invalid_versioning_event",
          "event is not part of the versioning lifecycle",
        );
    }
  }

  const definition: AggregateDefinition<
    VersionedState<T>,
    VersioningEvent<T>
  > = Object.freeze({ initial, evolve, decode });

  function load(events: readonly StoredEvent[]): LoadedVersionedAggregate<T> {
    return Object.freeze({ ...reconstruct(definition, events), stream });
  }

  function prepare(
    loaded: LoadedVersionedAggregate<T>,
    command: VersioningCommand<T>,
    occurredAt: string,
  ): PreparedVersioningCommand {
    if (!sameStream(loaded.stream))
      return reject(
        "wrong_stream",
        "loaded aggregate belongs to a different stream",
      );
    if (typeof loaded.revision !== "bigint" || loaded.revision < 0n)
      return reject(
        "invalid_stream_revision",
        "stream revision must be nonnegative",
      );
    const decided = decide(loaded.state, command);
    if (decided.length === 0)
      return { kind: "noop", observedRevision: loaded.revision };
    const events = decided.map(({ type, ...payload }) =>
      EventDraftSchema.parse({
        eventName: type,
        schemaVersion: 1,
        occurredAt,
        payload,
      }),
    );
    assertNoDirectPii(events);
    deepFreeze(events);
    return Object.freeze({
      kind: "append",
      stream,
      expectedRevision:
        loaded.revision === 0n
          ? Object.freeze({ kind: "no_stream" as const })
          : Object.freeze({
              kind: "exact" as const,
              revision: loaded.revision,
            }),
      events,
    });
  }

  /** Local editable copy; mutating or abandoning it has no aggregate effect. */
  function beginEdit(state: VersionedState<T>): {
    readonly token: DraftToken;
    content: T;
  } {
    const draft =
      state.draft ?? reject("no_draft", "there is no saved draft to edit");
    return {
      token: Object.freeze({ id: draft.id, revision: draft.revision }),
      content: JSON.parse(canonicalJson(draft.content)) as T,
    };
  }

  return Object.freeze({ definition, load, decide, prepare, beginEdit });
}
