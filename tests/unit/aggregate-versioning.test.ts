import { describe, expect, it } from "vitest";
import {
  createVersionedAggregate,
  getPublishedRevision,
  latestPublishedRevision,
  type VersioningCommand,
} from "@event-store/aggregate-sdk";
import {
  uuidv7,
  type StoredEvent,
  type EventDraft,
} from "@event-store/contracts";
import { z } from "zod";

const contentSchema = z.strictObject({
  title: z.string(),
  items: z.array(z.strictObject({ count: z.int().nonnegative() })),
});
type Content = z.infer<typeof contentSchema>;
const stream = {
  namespace: "catalog",
  aggregateType: "Document",
  aggregateId: uuidv7(),
};
const timestamp = "2026-08-04T10:12:18.120Z";
const aggregate = createVersionedAggregate(stream, (value) =>
  contentSchema.parse(value),
);
const makeContent = (title: string, count = 1): Content => ({
  title,
  items: [{ count }],
});

function envelope(event: EventDraft, revision: number): StoredEvent {
  return {
    ...event,
    ...stream,
    eventId: uuidv7(),
    eventNumber: String(revision + 100),
    streamRevision: String(revision),
    recordedAt: timestamp,
    producerService: "catalog-command",
    context: {
      requestId: uuidv7(),
      correlationId: uuidv7(),
      causationId: null,
      actor: { kind: "service", subjectRef: "test-editor" },
    },
  };
}
function harness() {
  const history: StoredEvent[] = [];
  const loaded = () => aggregate.load(history);
  function run(command: VersioningCommand<Content>) {
    const before = loaded();
    const result = aggregate.prepare(before, command, timestamp);
    if (result.kind === "append") {
      expect(result.expectedRevision).toEqual(
        history.length === 0
          ? { kind: "no_stream" }
          : { kind: "exact", revision: BigInt(history.length) },
      );
      for (const event of result.events)
        history.push(envelope(event, history.length + 1));
    }
    return loaded();
  }
  function open(value: Content = makeContent("initial")) {
    return run({
      type: "open-draft",
      source: { kind: "initial", content: value },
    });
  }
  function edit() {
    return aggregate.beginEdit(loaded().state);
  }
  function publish() {
    return run({ type: "publish-draft", token: edit().token });
  }
  return { history, loaded, run, open, edit, publish };
}

describe("explicit-save versioned aggregate lifecycle", () => {
  it("keeps local edits separate from persisted draft and publishes only saved content", () => {
    const h = harness();
    const source = makeContent("first");
    const opened = h.open(source);
    source.items[0]!.count = 88;
    const edit = h.edit();
    edit.content.items[0]!.count = 20;
    expect(h.loaded().state.draft?.content.items[0]?.count).toBe(1);
    expect(opened.state.draft?.content.items[0]?.count).toBe(1);
    expect(h.history).toHaveLength(1);
    const saved = h.run({
      type: "save-draft",
      token: edit.token,
      content: edit.content,
    });
    expect(saved.state.draft?.revision).toBe(1);
    edit.content.items[0]!.count = 42;
    expect(saved.state.draft?.content.items[0]?.count).toBe(20);
    const pending = h.edit();
    pending.content.title = "not saved";
    const published = h.run({ type: "publish-draft", token: pending.token });
    expect(published.state.draft).toBeNull();
    expect(published.state.history).toEqual([
      { version: 1, baseVersion: null, content: makeContent("first", 20) },
    ]);
    expect(published.revision).toBe(3n);
    expect(() => {
      (
        published.state.history[0]!.content.items[0] as { count: number }
      ).count = 5;
    }).toThrow(TypeError);
    expect(aggregate.load(h.history)).toEqual(published);
  });

  it("opens historical bases and creates new monotonically numbered immutable publications", () => {
    const h = harness();
    h.open(makeContent("one"));
    const original = h.publish();
    h.run({ type: "open-draft", source: { kind: "published", version: 1 } });
    const edit = h.edit();
    edit.content.title = "two";
    h.run({ type: "save-draft", token: edit.token, content: edit.content });
    h.publish();
    h.run({ type: "open-draft", source: { kind: "published", version: 1 } });
    const reverted = h.publish();
    expect(
      reverted.state.history.map(({ version, baseVersion, content }) => [
        version,
        baseVersion,
        content.title,
      ]),
    ).toEqual([
      [1, null, "one"],
      [2, 1, "two"],
      [3, 1, "one"],
    ]);
    expect(getPublishedRevision(reverted.state, 1)).toEqual(
      original.state.history[0],
    );
    expect(latestPublishedRevision(reverted.state)?.version).toBe(3);
    expect(original.state.history).toHaveLength(1);
    expect(reverted.state.draftSequence).toBe(3);
  });

  it("discards saved working changes without rewriting publication history, and never recycles draft IDs", () => {
    const h = harness();
    h.open();
    h.publish();
    h.run({ type: "open-draft", source: { kind: "published", version: 1 } });
    const edited = h.edit();
    edited.content.title = "discarded";
    h.run({ type: "save-draft", token: edited.token, content: edited.content });
    const current = h.edit().token;
    const discarded = h.run({ type: "discard-draft", token: current });
    expect(discarded.state.history).toEqual([
      { version: 1, baseVersion: null, content: makeContent("initial") },
    ]);
    expect(discarded.state.draft).toBeNull();
    const reopened = h.run({
      type: "open-draft",
      source: { kind: "published", version: 1 },
    });
    expect(reopened.state.draft).toMatchObject({
      id: 3,
      revision: 0,
      content: makeContent("initial"),
    });
    expect(() =>
      h.run({ type: "discard-draft", token: { id: 2, revision: 0 } }),
    ).toThrow("draft no longer exists or its saved revision changed");
  });

  it("returns no event for semantically equal saves and publication of unchanged content", () => {
    const h = harness();
    h.open();
    h.publish();
    h.run({ type: "open-draft", source: { kind: "published", version: 1 } });
    const before = h.loaded();
    const edit = h.edit();
    const reordered = { items: [{ count: 1 }], title: "initial" };
    expect(
      aggregate.prepare(
        before,
        { type: "save-draft", token: edit.token, content: reordered },
        timestamp,
      ),
    ).toEqual({ kind: "noop", observedRevision: before.revision });
    expect(h.run({ type: "publish-draft", token: edit.token })).toEqual(before);
    expect(h.loaded().state.draft).not.toBeNull();
    expect(h.history).toHaveLength(Number(before.revision));
  });

  it("requires exact saved draft token for save, publish and discard, in addition to stream CAS", () => {
    const h = harness();
    h.open();
    const left = h.edit();
    const right = h.edit();
    left.content.title = "left";
    right.content.title = "right";
    const before = h.loaded();
    const a = aggregate.prepare(
      before,
      { type: "save-draft", token: left.token, content: left.content },
      timestamp,
    );
    const b = aggregate.prepare(
      before,
      { type: "save-draft", token: right.token, content: right.content },
      timestamp,
    );
    expect(a).toMatchObject({
      kind: "append",
      expectedRevision: { kind: "exact", revision: 1n },
    });
    expect(b).toMatchObject({
      kind: "append",
      expectedRevision: { kind: "exact", revision: 1n },
    });
    h.run({ type: "save-draft", token: left.token, content: left.content });
    for (const command of [
      { type: "save-draft", token: right.token, content: left.content },
      { type: "publish-draft", token: right.token },
      { type: "discard-draft", token: right.token },
    ] as const) {
      expect(() => h.run(command)).toThrow(
        "draft no longer exists or its saved revision changed",
      );
    }
    expect(h.loaded().revision).toBe(2n);
  });

  it("rejects invalid transitions, unsupported events, mismatched streams and revision gaps during replay", () => {
    const h = harness();
    const token = { id: 1, revision: 0 };
    expect(() => h.edit()).toThrow("there is no saved draft");
    expect(() => h.run({ type: "publish-draft", token })).toThrow(
      "draft no longer exists",
    );
    expect(() =>
      h.run({ type: "open-draft", source: { kind: "published", version: 3 } }),
    ).toThrow("published version 3 does not exist");
    h.open();
    expect(() => h.open()).toThrow("discard or publish");
    h.publish();
    expect(() => h.open()).toThrow("must open from an existing publication");
    const [opened, published] = h.history;
    expect(() =>
      aggregate.load([{ ...opened!, aggregateId: uuidv7() }]),
    ).toThrow("another aggregate stream");
    expect(() => aggregate.load([{ ...opened!, schemaVersion: 2 }])).toThrow(
      "unsupported versioning event schema",
    );
    expect(() =>
      aggregate.load([{ ...opened!, eventName: "versioning.unknown" }]),
    ).toThrow("not part of the versioning lifecycle");
    expect(() =>
      aggregate.load([
        { ...opened!, payload: { ...opened!.payload, extra: true } },
      ]),
    ).toThrow("unexpected or missing");
    expect(() =>
      aggregate.load([opened!, { ...published!, streamRevision: "3" }]),
    ).toThrow("event_gap");
    expect(() =>
      aggregate.load([
        opened!,
        {
          ...published!,
          payload: { ...published!.payload, publishedVersion: 2 },
        },
      ]),
    ).toThrow("must advance its version");
    expect(() =>
      aggregate.load([
        opened!,
        { ...published!, payload: { ...published!.payload, draftRevision: 1 } },
      ]),
    ).toThrow("draft no longer exists");
    const other = createVersionedAggregate(
      { ...stream, aggregateId: uuidv7() },
      (value) => contentSchema.parse(value),
    );
    expect(() =>
      other.prepare(
        h.loaded(),
        { type: "open-draft", source: { kind: "published", version: 1 } },
        timestamp,
      ),
    ).toThrow("different stream");
  });

  it("rejects lossy JSON and transforming validation before producing events", () => {
    const arbitrary = createVersionedAggregate(stream, (value) => value);
    const initial = arbitrary.load([]);
    const cycle: { self?: unknown } = {};
    cycle.self = cycle;
    const getter = Object.defineProperty({}, "value", {
      get: () => 1,
      enumerable: true,
    });
    for (const value of [
      new Date(),
      new Array(3),
      cycle,
      getter,
      { value: undefined },
      { value: Infinity },
    ]) {
      expect(() =>
        arbitrary.prepare(
          initial,
          { type: "open-draft", source: { kind: "initial", content: value } },
          timestamp,
        ),
      ).toThrow();
    }
    expect(() =>
      arbitrary.prepare(
        initial,
        {
          type: "open-draft",
          source: {
            kind: "initial",
            content: { email: "test@example.invalid" },
          },
        },
        timestamp,
      ),
    ).toThrow("direct PII field is prohibited");
    const transforming = createVersionedAggregate(stream, () => ({
      transformed: true,
    }));
    expect(() =>
      transforming.prepare(
        transforming.load([]),
        {
          type: "open-draft",
          source: { kind: "initial", content: { transformed: false } },
        },
        timestamp,
      ),
    ).toThrow("must preserve the JSON value");
  });
});
