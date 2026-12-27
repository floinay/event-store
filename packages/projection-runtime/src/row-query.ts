import { createHash } from "node:crypto";
import type { Pool } from "pg";
import type { CollectionRow } from "./row-journal.js";

export type RowFieldType = "string" | "number" | "boolean";
export type RowFieldSchema = Readonly<Record<string, RowFieldType>>;
export type FieldValue<T extends RowFieldType> = T extends "number"
  ? number
  : T extends "boolean"
    ? boolean
    : string;
export type RowPredicate<S extends RowFieldSchema> = {
  [K in Extract<keyof S, string>]: {
    field: K;
    op: "eq" | "lt" | "lte" | "gt" | "gte";
    value: FieldValue<S[K]>;
  };
}[Extract<keyof S, string>];
export interface RowQuery<S extends RowFieldSchema> {
  where?: readonly RowPredicate<S>[];
  order?: { field: Extract<keyof S, string>; direction: "asc" | "desc" };
  select?: readonly Extract<keyof S, string>[];
  limit?: number;
  after?: string;
}
export type RowQueryResult =
  | {
      type: "page";
      revision: string;
      generation: string;
      rows: CollectionRow[];
      nextAfter?: string;
    }
  | { type: "resync" };
interface QueryCursor {
  hash: string;
  generation: string;
  revision: string;
  entityId: string;
  sortValue: string;
}
const ops = { eq: "=", lt: "<", lte: "<=", gt: ">", gte: ">=" } as const;
function safeKey(value: unknown): value is string {
  return (
    typeof value === "string" &&
    value.length > 0 &&
    value.length <= 256 &&
    [...value].every((c) => c.charCodeAt(0) >= 32)
  );
}
function encode(cursor: QueryCursor): string {
  return Buffer.from(JSON.stringify(cursor)).toString("base64url");
}
function decode(value: string): QueryCursor | undefined {
  try {
    if (value.length > 2048) return;
    const cursor = JSON.parse(
      Buffer.from(value, "base64url").toString("utf8"),
    ) as Partial<QueryCursor>;
    if (
      typeof cursor.hash !== "string" ||
      typeof cursor.generation !== "string" ||
      typeof cursor.revision !== "string" ||
      !safeKey(cursor.entityId) ||
      typeof cursor.sortValue !== "string" ||
      cursor.sortValue.length > 256 ||
      !/^(0|[1-9][0-9]{0,18})$/.test(cursor.revision)
    )
      return;
    return cursor as QueryCursor;
  } catch {
    return;
  }
}
function kind(value: unknown, type: RowFieldType): boolean {
  return (
    typeof value === type &&
    (type !== "number" || Number.isFinite(value)) &&
    (type !== "string" || (value as string).length <= 256)
  );
}
/** Compile a bounded type-aware query against the generic JSONB materialized
 * row table. Only registered field names and closed operators are accepted;
 * values and names are bound parameters. This is not an arbitrary SQL API. */
export class PostgresRowQuery<S extends RowFieldSchema> {
  private readonly fields: Readonly<S>;
  constructor(
    private readonly pool: Pool,
    private readonly projection: string,
    fields: S,
  ) {
    for (const [field, type] of Object.entries(fields))
      if (!safeKey(field) || !["string", "number", "boolean"].includes(type))
        throw new Error("invalid field declaration");
    this.fields = Object.freeze({ ...fields });
  }
  async query(scope: string, request: RowQuery<S>): Promise<RowQueryResult> {
    if (!safeKey(scope)) throw new Error("invalid query scope");
    const limit = request.limit ?? 25;
    if (!Number.isSafeInteger(limit) || limit < 1 || limit > 50)
      throw new Error("query limit must be 1..50");
    const where = request.where ?? [];
    if (where.length > 8) throw new Error("too many query predicates");
    const select = request.select;
    if (
      select &&
      (select.length < 1 ||
        select.length > 20 ||
        new Set(select).size !== select.length)
    )
      throw new Error("invalid field selection");
    const fieldType = (name: string): RowFieldType => {
      if (!Object.hasOwn(this.fields, name))
        throw new Error("unknown query field");
      return this.fields[name]!;
    };
    for (const field of select ?? []) fieldType(field);
    const direction = request.order?.direction ?? "asc";
    if (direction !== "asc" && direction !== "desc")
      throw new Error("invalid sort direction");
    const sortField = request.order?.field;
    const sortType = sortField === undefined ? "string" : fieldType(sortField);
    // Query cursors fence generation, current revision, scope and entire request.
    // Any mutation invalidates pagination (use stable snapshot pages otherwise).
    const hash = createHash("sha256")
      .update(
        JSON.stringify([
          this.projection,
          scope,
          where,
          request.order ?? null,
          select ?? null,
          limit,
          Object.entries(this.fields).sort(),
        ]),
      )
      .digest("hex");
    const cursor =
      request.after === undefined ? undefined : decode(request.after);
    if (request.after !== undefined && (!cursor || cursor.hash !== hash))
      return { type: "resync" };
    const args: unknown[] = [this.projection, scope];
    const param = (value: unknown) => {
      args.push(value);
      return `$${args.length}`;
    };
    const cast = (type: RowFieldType) =>
      type === "number" ? "numeric" : type === "boolean" ? "boolean" : "text";
    const expr = (name: string, type: RowFieldType) => {
      const f = param(name);
      return `(CASE WHEN jsonb_typeof(v.state->${f}::text)='${type}' THEN (v.state->>${f}::text)::${cast(type)} END)${type === "string" ? ' COLLATE "C"' : ""}`;
    };
    const predicates: string[] = [];
    for (const clause of where) {
      const type = fieldType(clause.field);
      if (
        !Object.hasOwn(ops, clause.op) ||
        !kind(clause.value, type) ||
        (type === "boolean" && clause.op !== "eq")
      )
        throw new Error("invalid typed predicate");
      predicates.push(
        `${expr(clause.field, type)} ${ops[clause.op]} ${param(clause.value)}::${cast(type)}`,
      );
    }
    const orderValue =
      sortField === undefined
        ? 'v.entity_id COLLATE "C"'
        : expr(sortField, sortType);
    if (sortField !== undefined) predicates.push(`${orderValue} IS NOT NULL`);
    if (cursor) {
      if (
        sortType === "number" &&
        !/^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$/.test(cursor.sortValue)
      )
        return { type: "resync" };
      if (
        sortType === "boolean" &&
        !["true", "false"].includes(cursor.sortValue)
      )
        return { type: "resync" };
      const op = direction === "asc" ? ">" : "<";
      predicates.push(
        `(${orderValue},v.entity_id COLLATE "C") ${op} (${param(cursor.sortValue)}::${cast(sortType)},${param(cursor.entityId)}::text COLLATE "C")`,
      );
    }
    const selection =
      select === undefined
        ? "v.state"
        : `COALESCE((SELECT jsonb_object_agg(key,value) FROM jsonb_each(CASE WHEN jsonb_typeof(v.state)='object' THEN v.state ELSE '{}'::jsonb END) WHERE key=ANY(${param(select)}::text[])),'{}'::jsonb)`;
    const order = direction === "asc" ? "ASC" : "DESC";
    const max = param(limit + 1);
    const { rows } = await this.pool.query<{
      generation_id: string;
      head: string;
      entity_id: string | null;
      revision: string | null;
      sort_value: string | null;
      state: unknown;
    }>(
      `SELECT h.generation_id::text,h.revision::text AS head,q.entity_id,q.revision::text,q.sort_value,q.state FROM projection_runtime.row_heads h JOIN projection_runtime.generations g USING(projection_name,generation_id)
  LEFT JOIN LATERAL (SELECT v.entity_id,v.revision,(${orderValue})::text AS sort_value,${selection} AS state,row_number() OVER(ORDER BY ${orderValue} ${order},v.entity_id ${order}) AS ordinal FROM projection_runtime.row_values v WHERE v.projection_name=h.projection_name AND v.generation_id=h.generation_id AND v.scope_key=h.scope_key ${predicates.length ? `AND ${predicates.join(" AND ")}` : ""} ORDER BY ordinal LIMIT ${max}::int) q ON true WHERE h.projection_name=$1 AND h.scope_key=$2 AND g.status='active' ORDER BY q.ordinal`,
      args,
    );
    const head = rows[0];
    if (
      !head ||
      (cursor &&
        (cursor.generation !== head.generation_id ||
          cursor.revision !== head.head))
    )
      return { type: "resync" };
    const values = rows
      .filter(
        (
          row,
        ): row is typeof row & {
          entity_id: string;
          revision: string;
          sort_value: string;
        } =>
          row.entity_id !== null &&
          row.revision !== null &&
          row.sort_value !== null,
      )
      .slice(0, limit);
    const result = values.map((row) => ({
      entityId: row.entity_id,
      revision: row.revision,
      state: row.state,
    }));
    const last = values.at(-1);
    if (rows.length > limit && last && last.sort_value.length > 256)
      throw new Error("sort key exceeds cursor limit");
    return {
      type: "page",
      revision: head.head,
      generation: head.generation_id,
      rows: result,
      ...(rows.length > limit && last
        ? {
            nextAfter: encode({
              hash,
              generation: head.generation_id,
              revision: head.head,
              entityId: last.entity_id,
              sortValue: last.sort_value,
            }),
          }
        : {}),
    };
  }
}
