import type { Pool } from "pg";
import {
  ProjectionCheckpointStore,
  ProjectionTransactionRunner,
  type ProjectionIdentity,
} from "./index.js";
import type { TypedProjectionDispatcher } from "./dispatch.js";
import {
  SourceBackfill,
  type SourceBackfillOptions,
} from "./source-backfill.js";
import type { SharedProjectionTarget } from "./shared-kafka.js";

/** Binds one generation, pool and route registry to both runtime phases.
 * It does not create/activate generations or acquire privileged source access. */
export function createTypedProjectionRuntime(
  pool: Pool,
  identity: ProjectionIdentity,
  dispatcher: TypedProjectionDispatcher,
): {
  readonly target: SharedProjectionTarget;
  readonly createSourceBackfill: (
    namespace: string,
    options?: Omit<SourceBackfillOptions, "expectedNamespace">,
  ) => SourceBackfill;
} {
  const stable = Object.freeze({ ...identity });
  // Exact historical versions are registered by the dispatcher. An identity
  // transformer leaves unrelated events skippable and canonical data intact.
  const runner = new ProjectionTransactionRunner(
    pool,
    stable,
    (event) => event,
  );
  const checkpoint = new ProjectionCheckpointStore(pool, stable);
  const target = Object.freeze({
    runner,
    checkpoint,
    apply: dispatcher.handler(),
  });
  return Object.freeze({
    target,
    createSourceBackfill(namespace, options = {}) {
      return new SourceBackfill(
        pool,
        runner,
        dispatcher.namespaceHandler(namespace, "bootstrap"),
        { ...options, expectedNamespace: namespace },
      );
    },
  });
}
