import {
  GenericContainer,
  Network,
  RandomPortGenerator,
  Wait,
} from "testcontainers";
import {
  ToxiProxyContainer,
  type CreatedProxy,
  type TPClient,
} from "@testcontainers/toxiproxy";
import { Pool } from "pg";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { migrate } from "@event-store/migrate";
import { KafkaJS } from "@confluentinc/kafka-javascript";
import { uuidv7 } from "@event-store/contracts";

const connectTestImage = "event-store-connect-test:local";
let connectTestImageBuild: Promise<void> | undefined;

async function connectContainer(): Promise<GenericContainer> {
  if (connectTestImageBuild === undefined) {
    connectTestImageBuild = GenericContainer.fromDockerfile(
      join(process.cwd(), "tests/fixtures"),
      "Connect.Dockerfile",
    )
      .build(connectTestImage)
      .then(() => undefined);
  }
  await connectTestImageBuild;
  return new GenericContainer(connectTestImage);
}

export class EventStoreStack {
  #network?: Network;
  #postgres?: Awaited<ReturnType<GenericContainer["start"]>>;
  #kafka?: Awaited<ReturnType<GenericContainer["start"]>>;
  #connect?: Awaited<ReturnType<GenericContainer["start"]>>;
  #toxiproxy?: Awaited<ReturnType<ToxiProxyContainer["start"]>>;
  #postgresConnectProxy?: CreatedProxy;
  #consumerPostgresProxy?: CreatedProxy;
  #connectKafkaProxy?: CreatedProxy;
  #connectUsesToxiproxy = false;
  #connectUsesKafkaProxy = false;
  #productionResources = false;
  #walBudgetBytes = 8n * 1024n ** 3n;
  #slotWalKeepBytes = 8n * 1024n ** 3n;

  /** Benchmark-only snapshots of these fixture containers, not host-wide stats.
   * cgroup v2 counters are optional on different Docker runtimes. */
  async benchmarkCgroupCounters(): Promise<
    Record<
      string,
      {
        cpuUsec: string | null;
        memoryBytes: string | null;
        readBytes: string | null;
        writeBytes: string | null;
      }
    >
  > {
    const results: Record<
      string,
      {
        cpuUsec: string | null;
        memoryBytes: string | null;
        readBytes: string | null;
        writeBytes: string | null;
      }
    > = {};
    for (const [name, container] of [
      ["postgres", this.#postgres],
      ["kafka", this.#kafka],
      ["connect", this.#connect],
    ] as const) {
      if (container === undefined) continue;
      const result = await container
        .exec([
          "sh",
          "-c",
          "echo CPU; cat /sys/fs/cgroup/cpu.stat 2>/dev/null; echo MEM; cat /sys/fs/cgroup/memory.current 2>/dev/null; echo IO; cat /sys/fs/cgroup/io.stat 2>/dev/null; true",
        ])
        .catch(() => undefined);
      const output = result?.stdout ?? "";
      const cpu = output.match(/^usage_usec (\d+)$/m)?.[1] ?? null;
      const memory = output.match(/^MEM\n(\d+)$/m)?.[1] ?? null;
      const io = output.split("\nIO\n")[1] ?? "";
      const sum = (pattern: RegExp): string | null => {
        const matches = [...io.matchAll(pattern)];
        return matches.length === 0
          ? null
          : matches.reduce((n, m) => n + BigInt(m[1]!), 0n).toString();
      };
      results[name] = {
        cpuUsec: cpu,
        memoryBytes: memory,
        readBytes: sum(/(?:^|\s)rbytes=(\d+)/gm),
        writeBytes: sum(/(?:^|\s)wbytes=(\d+)/gm),
      };
    }
    return results;
  }

  async createPitrBaseBackup(): Promise<{
    basePath: string;
    archivePath: string;
  }> {
    if (this.#postgres === undefined) throw new Error("stack is not started");
    const basePath = `/tmp/pitr-base-${randomUUID()}`;
    const backup = await this.#postgres.exec([
      "bash",
      "-ceu",
      `PGPASSWORD=postgres pg_basebackup -h 127.0.0.1 -U postgres -D ${basePath} -X stream -Fp`,
    ]);
    if (backup.exitCode !== 0)
      throw new Error(`pg_basebackup failed: ${backup.stderr}`);
    return { basePath, archivePath: "/var/lib/postgresql/archive" };
  }

  async restorePitr(
    backup: { basePath: string; archivePath: string },
    targetTime: string,
  ): Promise<{ databaseUrl: string; stop: () => Promise<void> }> {
    if (this.#postgres === undefined || this.#network === undefined)
      throw new Error("stack is not started");
    const flush = await this.#postgres.exec([
      "bash",
      "-ceu",
      "psql -U postgres -d event_store -c 'CHECKPOINT; SELECT pg_switch_wal(); CHECKPOINT; SELECT pg_switch_wal()'",
    ]);
    if (flush.exitCode !== 0)
      throw new Error(`could not archive WAL for PITR: ${flush.stderr}`);
    const restored = await new GenericContainer("postgres:18.4-bookworm")
      .withEntrypoint(["bash"])
      .withCommand(["-ceu", "while true; do sleep 1; done"])
      .withNetwork(this.#network)
      .withNetworkAliases("pitr-restored")
      .withExposedPorts(5432)
      .withWaitStrategy(Wait.forSuccessfulCommand("true"))
      .start();
    try {
      const createRestoreDirectory = await restored.exec([
        "mkdir",
        "-p",
        "/restore",
      ]);
      if (createRestoreDirectory.exitCode !== 0)
        throw new Error(
          `could not prepare PITR directory: ${createRestoreDirectory.stderr}`,
        );
      await restored.copyArchiveToContainer(
        await this.#postgres.copyArchiveFromContainer(backup.basePath),
        "/restore",
      );
      await restored.copyArchiveToContainer(
        await this.#postgres.copyArchiveFromContainer(backup.archivePath),
        "/restore",
      );
      const configure = await restored.exec([
        "bash",
        "-ceu",
        `mv /restore/${backup.basePath.split("/").at(-1)} /restore/data
         cat >> /restore/data/postgresql.auto.conf <<'EOF'
restore_command = 'cp /restore/archive/%f %p'
recovery_target_time = '${targetTime.replaceAll("'", "''")}'
recovery_target_action = 'promote'
EOF
         touch /restore/data/recovery.signal
         chown -R postgres:postgres /restore
         gosu postgres postgres -D /restore/data \
           -c listen_addresses='*' \
           -c wal_level=logical \
           -c max_replication_slots=10 \
           -c max_wal_senders=10 \
           > /tmp/restored-postgres.log 2>&1 &`,
      ]);
      if (configure.exitCode !== 0)
        throw new Error(
          `could not configure restored PostgreSQL: ${configure.stderr}`,
        );
      const databaseUrl = `postgresql://postgres:postgres@${restored.getHost()}:${restored.getMappedPort(5432)}/event_store`;
      const deadline = Date.now() + 60_000;
      while (Date.now() < deadline) {
        const pool = new Pool({ connectionString: databaseUrl });
        try {
          const status = await pool.query<{ promoted: boolean }>(
            "SELECT NOT pg_is_in_recovery() AS promoted",
          );
          await pool.end();
          if (status.rows[0]?.promoted)
            return {
              databaseUrl,
              stop: () => restored.stop().then(() => undefined),
            };
          await new Promise((resolve) => setTimeout(resolve, 250));
        } catch {
          await pool.end().catch(() => undefined);
          await new Promise((resolve) => setTimeout(resolve, 250));
        }
      }
      throw new Error("restored PostgreSQL did not become ready within 60s");
    } catch (error) {
      await restored.stop().catch(() => undefined);
      throw error;
    }
  }

  get databaseUrl(): string {
    if (this.#postgres === undefined) throw new Error("stack is not started");
    return `postgresql://postgres:postgres@${this.#postgres.getHost()}:${this.#postgres.getMappedPort(5432)}/event_store`;
  }

  get connectUrl(): string {
    if (this.#connect === undefined) throw new Error("stack is not started");
    return `http://${this.#connect.getHost()}:${this.#connect.getMappedPort(8083)}`;
  }

  get consumerDatabaseUrl(): string {
    if (
      this.#toxiproxy === undefined ||
      this.#consumerPostgresProxy === undefined
    )
      throw new Error("consumer PostgreSQL Toxiproxy is not configured");
    return `postgresql://postgres:postgres@${this.#toxiproxy.getHost()}:${this.#toxiproxy.getMappedPort(8668)}/event_store`;
  }

  async start(
    options: {
      cdc?: boolean;
      toxiproxy?: boolean;
      connectKafkaProxy?: boolean;
      productionResources?: boolean;
      /** Start only PostgreSQL; the caller applies migrations explicitly. */
      migrate?: boolean;
      walBudgetBytes?: bigint;
      /**
       * Test-only physical WAL retention ceiling. It can exceed the admission
       * budget so a test can exercise admission before PostgreSQL invalidates
       * the logical slot.
       */
      slotWalKeepBytes?: bigint;
    } = {},
  ): Promise<void> {
    if (options.walBudgetBytes !== undefined && options.walBudgetBytes < 1n)
      throw new TypeError("walBudgetBytes must be a positive bigint");
    if (options.slotWalKeepBytes !== undefined && options.slotWalKeepBytes < 1n)
      throw new TypeError("slotWalKeepBytes must be a positive bigint");
    this.#walBudgetBytes = options.walBudgetBytes ?? 8n * 1024n ** 3n;
    this.#slotWalKeepBytes = options.slotWalKeepBytes ?? this.#walBudgetBytes;
    if (this.#slotWalKeepBytes < this.#walBudgetBytes)
      throw new TypeError("slotWalKeepBytes must not be below walBudgetBytes");
    const walKeepSizeMb =
      (this.#slotWalKeepBytes + 1024n ** 2n - 1n) / 1024n ** 2n;
    this.#productionResources = options.productionResources === true;
    this.#network = await new Network().start();
    this.#postgres = await new GenericContainer("postgres:18.4-bookworm")
      .withEnvironment({
        POSTGRES_USER: "postgres",
        POSTGRES_PASSWORD: "postgres",
        POSTGRES_DB: "event_store",
      })
      .withCommand([
        "postgres",
        "-c",
        "wal_level=logical",
        "-c",
        "max_replication_slots=10",
        "-c",
        "max_wal_senders=10",
        "-c",
        `max_slot_wal_keep_size=${walKeepSizeMb}MB`,
        "-c",
        "synchronous_commit=on",
        "-c",
        "track_commit_timestamp=off",
        "-c",
        "archive_mode=on",
        "-c",
        // PITR tests explicitly switch WAL. A one-second archive timeout
        // creates empty 16 MiB segments and corrupts retained-WAL recovery
        // measurements while a test is waiting for CDC catch-up.
        "archive_timeout=1h",
        "-c",
        "archive_command=mkdir -p /var/lib/postgresql/archive && test ! -f /var/lib/postgresql/archive/%f && cp %p /var/lib/postgresql/archive/%f",
      ])
      .withNetwork(this.#network)
      .withNetworkAliases("postgres")
      .withResourcesQuota(
        this.#productionResources ? { cpu: 8, memory: 32 } : {},
      )
      .withExposedPorts(5432)
      // The official image logs readiness once for bootstrap and again for its TCP server.
      .withWaitStrategy(
        Wait.forLogMessage(/database system is ready to accept connections/, 2),
      )
      .start();
    if (options.migrate === false) {
      if (options.cdc === true)
        throw new TypeError("CDC requires a migrated Event Store database");
      return;
    }
    await migrate(this.databaseUrl, true);
    if (options.cdc !== true) {
      // Storage-only tests intentionally do not start CDC. Production remains
      // fail-closed until bootstrap has proved the slot and connector ready.
      const database = new Pool({ connectionString: this.databaseUrl });
      await database.query(
        "UPDATE event_store.runtime_config SET append_admission_enabled=false WHERE singleton",
      );
      await database.end();
      return;
    }
    if (options.toxiproxy === true) {
      this.#toxiproxy = await new ToxiProxyContainer(
        "ghcr.io/shopify/toxiproxy:2.12.0",
      )
        .withNetwork(this.#network)
        .withNetworkAliases("toxiproxy")
        .withExposedPorts(8668)
        .start();
      this.#postgresConnectProxy = await this.#toxiproxy.createProxy({
        name: "postgres-connect",
        upstream: "postgres:5432",
      });
      this.#connectKafkaProxy = await this.#toxiproxy.createProxy({
        name: "connect-kafka",
        listen: "0.0.0.0:8667",
        upstream: "kafka:29094",
      });
      this.#consumerPostgresProxy = await this.#toxiproxy.createProxy({
        name: "consumer-postgres",
        listen: "0.0.0.0:8668",
        upstream: "postgres:5432",
      });
    }
    const database = new Pool({ connectionString: this.databaseUrl });
    await database.query("ALTER ROLE event_store_cdc PASSWORD 'cdc'");
    await database.query(
      "SELECT pg_create_logical_replication_slot('event_store_live', 'pgoutput', false, false, true)",
    );
    await database.end();
    const kafkaExternalPort = await new RandomPortGenerator().generatePort();
    this.#kafka = await new GenericContainer("apache/kafka:4.3.1")
      .withEnvironment({
        KAFKA_NODE_ID: "1",
        KAFKA_PROCESS_ROLES: "broker,controller",
        KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka:29093",
        KAFKA_LISTENERS:
          "PLAINTEXT://kafka:29092,CONTROLLER://kafka:29093,CONNECT://kafka:29094,EXTERNAL://0.0.0.0:9092",
        KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://kafka:29092,CONNECT://toxiproxy:8667,EXTERNAL://localhost:${kafkaExternalPort}`,
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP:
          "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,CONNECT:PLAINTEXT,EXTERNAL:PLAINTEXT",
        KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT",
        KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER",
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: "1",
        KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: "1",
        KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: "1",
        KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false",
      })
      .withNetwork(this.#network)
      .withNetworkAliases("kafka")
      .withResourcesQuota(
        this.#productionResources ? { cpu: 8, memory: 32 } : {},
      )
      .withExposedPorts({ container: 9092, host: kafkaExternalPort })
      .withWaitStrategy(Wait.forLogMessage(/Kafka Server started/))
      .start();
    const kafka = new KafkaJS.Kafka({
      kafkaJS: {
        brokers: [`${this.#kafka.getHost()}:${kafkaExternalPort}`],
      },
    });
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({
      topics: [
        {
          topic: "event-store.events.v1",
          numPartitions: 24,
          replicationFactor: 1,
        },
        {
          topic: "event-store.projection-dlq.v1",
          numPartitions: 24,
          replicationFactor: 1,
          configEntries: [
            { name: "cleanup.policy", value: "delete" },
            { name: "retention.ms", value: String(30 * 24 * 60 * 60 * 1_000) },
          ],
        },
        {
          topic: "__debezium-heartbeat.event-store-live",
          numPartitions: 1,
          replicationFactor: 1,
          configEntries: [
            { name: "cleanup.policy", value: "delete" },
            { name: "retention.ms", value: String(24 * 60 * 60 * 1_000) },
          ],
        },
        {
          topic: "_connect-event-store-configs",
          numPartitions: 1,
          replicationFactor: 1,
          configEntries: [{ name: "cleanup.policy", value: "compact" }],
        },
        {
          topic: "_connect-event-store-offsets",
          numPartitions: 25,
          replicationFactor: 1,
          configEntries: [{ name: "cleanup.policy", value: "compact" }],
        },
        {
          topic: "_connect-event-store-status",
          numPartitions: 5,
          replicationFactor: 1,
          configEntries: [{ name: "cleanup.policy", value: "compact" }],
        },
      ],
    });
    await admin.disconnect();
    this.#connectUsesKafkaProxy = options.connectKafkaProxy === true;
    await this.startConnect(options.toxiproxy === true);
    await this.waitForLiveSlotActive();
    const admission = new Pool({ connectionString: this.databaseUrl });
    try {
      await admission.query("SELECT event_store.enable_append_admission($1)", [
        this.#walBudgetBytes.toString(),
      ]);
    } finally {
      await admission.end();
    }
  }

  async startConnect(
    viaToxiproxy = this.#connectUsesToxiproxy,
    waitForConnector = true,
  ): Promise<void> {
    if (this.#network === undefined)
      throw new Error("CDC stack network is not started");
    this.#connectUsesToxiproxy = viaToxiproxy;
    this.#connect = await (
      await connectContainer()
    )
      .withEnvironment({
        BOOTSTRAP_SERVERS: this.#connectUsesKafkaProxy
          ? "toxiproxy:8667"
          : "kafka:29092",
        GROUP_ID: "event-store-connect",
        CONFIG_STORAGE_TOPIC: "_connect-event-store-configs",
        OFFSET_STORAGE_TOPIC: "_connect-event-store-offsets",
        STATUS_STORAGE_TOPIC: "_connect-event-store-status",
        CONFIG_STORAGE_REPLICATION_FACTOR: "1",
        OFFSET_STORAGE_REPLICATION_FACTOR: "1",
        STATUS_STORAGE_REPLICATION_FACTOR: "1",
        OFFSET_FLUSH_INTERVAL_MS: "1000",
        KEY_CONVERTER: "org.apache.kafka.connect.storage.StringConverter",
        VALUE_CONVERTER: "org.apache.kafka.connect.storage.StringConverter",
        HEADER_CONVERTER:
          "org.apache.kafka.connect.storage.SimpleHeaderConverter",
        EXACTLY_ONCE_SOURCE_SUPPORT: "enabled",
        CONNECT_EXACTLY_ONCE_SOURCE_SUPPORT: "enabled",
        TOPIC_CREATION_ENABLE: "false",
        PRODUCER_ACKS: "all",
        PRODUCER_ENABLE_IDEMPOTENCE: "true",
        PRODUCER_LINGER_MS: "0",
        PRODUCER_COMPRESSION_TYPE: "lz4",
        PRODUCER_MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION: "5",
        CONSUMER_ISOLATION_LEVEL: "read_committed",
      })
      .withNetwork(this.#network)
      .withNetworkAliases("connect")
      .withResourcesQuota(
        this.#productionResources ? { cpu: 2, memory: 4 } : {},
      )
      .withAddedCapabilities("NET_ADMIN")
      .withExposedPorts(8083)
      .withWaitStrategy(Wait.forHttp("/connector-plugins", 8083))
      .start();
    await this.createConnector(viaToxiproxy, waitForConnector);
  }

  async createConnector(
    viaToxiproxy = false,
    waitForConnector = true,
  ): Promise<void> {
    const response = await fetch(
      `${this.connectUrl}/connectors/event-store-live/config`,
      {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          "connector.class":
            "io.debezium.connector.postgresql.PostgresConnector",
          "tasks.max": "1",
          "database.hostname": viaToxiproxy ? "toxiproxy" : "postgres",
          "database.port": viaToxiproxy ? "8666" : "5432",
          "database.user": "event_store_cdc",
          "database.password": "cdc",
          "database.dbname": "event_store",
          "topic.prefix": "event-store-live",
          "plugin.name": "pgoutput",
          "publication.name": "event_store_events",
          "publication.autocreate.mode": "disabled",
          "slot.name": "event_store_live",
          "slot.drop.on.stop": "false",
          "slot.failover": "true",
          "schema.include.list": "event_store",
          "table.include.list": "event_store.events",
          "snapshot.mode": "no_data",
          "poll.interval.ms": "5",
          "max.batch.size": "2048",
          "max.queue.size": "8192",
          "max.queue.size.in.bytes": "268435456",
          "lsn.flush.mode": "connector",
          "status.update.interval.ms": "1000",
          "offset.mismatch.strategy": "trust_slot",
          "exactly.once.support": "required",
          "transaction.boundary": "poll",
          "heartbeat.interval.ms": "5000",
          "provide.transaction.metadata": "false",
          "producer.override.acks": "all",
          "producer.override.enable.idempotence": "true",
          "producer.override.linger.ms": "0",
          "producer.override.compression.type": "lz4",
          "producer.override.max.in.flight.requests.per.connection": "5",
          "errors.tolerance": "none",
          predicates: "isCanonicalEvents",
          "predicates.isCanonicalEvents.type":
            "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
          "predicates.isCanonicalEvents.pattern":
            "event-store-live\\.event_store\\.events",
          transforms: "outbox",
          "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
          "transforms.outbox.predicate": "isCanonicalEvents",
          "transforms.outbox.table.field.event.id": "event_id",
          "transforms.outbox.table.field.event.key": "partition_key",
          "transforms.outbox.table.field.event.type": "event_name",
          "transforms.outbox.table.field.event.payload": "event_envelope_kafka",
          "transforms.outbox.table.field.event.timestamp": "recorded_at_kafka",
          "transforms.outbox.route.by.field": "topic_route",
          "transforms.outbox.route.topic.regex": "(.*)",
          "transforms.outbox.route.topic.replacement": "$1.events.v1",
          "transforms.outbox.table.expand.json.payload": "false",
          "transforms.outbox.table.op.invalid.behavior": "fatal",
          "transforms.outbox.route.tombstone.on.empty.payload": "false",
          "transforms.outbox.table.fields.additional.placement":
            "event_id:header:id,event_name:header:type,envelope_sha256:header:envelopeHash,namespace:header:namespace,aggregate_type:header:aggregateType,stream_revision:header:streamRevision",
        }),
      },
    );
    if (!response.ok)
      throw new Error(`connector creation failed: ${await response.text()}`);
    if (!waitForConnector) return;
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const status = await fetch(
        `${this.connectUrl}/connectors/event-store-live/status`,
      ).then(
        (result) =>
          result.json() as Promise<{
            connector?: { state?: string };
            tasks?: { state?: string }[];
          }>,
      );
      if (
        status.connector?.state === "RUNNING" &&
        status.tasks?.[0]?.state === "RUNNING"
      )
        return;
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error("connector did not become RUNNING");
  }

  async createSnapshotRecoveryConnector(
    recoveryId: string,
    slotName: string,
    databaseHostname = "postgres",
  ): Promise<string> {
    if (!/^[a-z0-9-]{1,63}$/.test(recoveryId))
      throw new Error("recoveryId must be lowercase alphanumeric/hyphen");
    if (!/^event_store_[a-z0-9_]{1,50}$/.test(slotName))
      throw new Error("slotName must be an event_store logical slot");
    const name = `event-store-recovery-${recoveryId}`;
    const response = await fetch(
      `${this.connectUrl}/connectors/${name}/config`,
      {
        method: "PUT",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          "connector.class":
            "io.debezium.connector.postgresql.PostgresConnector",
          "tasks.max": "1",
          "database.hostname": databaseHostname,
          "database.port": "5432",
          "database.user": "event_store_cdc",
          "database.password": "cdc",
          "database.dbname": "event_store",
          "topic.prefix": `event-store-recovery-${recoveryId}`,
          "plugin.name": "pgoutput",
          "publication.name": "event_store_events",
          "publication.autocreate.mode": "disabled",
          "slot.name": slotName,
          "slot.drop.on.stop": "false",
          "slot.failover": "true",
          "schema.include.list": "event_store",
          "table.include.list": "event_store.events",
          "snapshot.mode": "initial",
          "snapshot.select.statement.overrides": "event_store.events",
          "snapshot.select.statement.overrides.event_store.events":
            "SELECT * FROM event_store.events ORDER BY event_number",
          "poll.interval.ms": "5",
          "max.batch.size": "2048",
          "max.queue.size": "8192",
          "max.queue.size.in.bytes": "268435456",
          "lsn.flush.mode": "connector",
          "status.update.interval.ms": "1000",
          "offset.mismatch.strategy": "trust_slot",
          "exactly.once.support": "required",
          "transaction.boundary": "poll",
          "provide.transaction.metadata": "false",
          "producer.override.acks": "all",
          "producer.override.enable.idempotence": "true",
          "producer.override.linger.ms": "0",
          "producer.override.compression.type": "lz4",
          "producer.override.max.in.flight.requests.per.connection": "5",
          "errors.tolerance": "none",
          predicates: "isCanonicalEvents",
          "predicates.isCanonicalEvents.type":
            "org.apache.kafka.connect.transforms.predicates.TopicNameMatches",
          "predicates.isCanonicalEvents.pattern": `event-store-recovery-${recoveryId}\\.event_store\\.events`,
          transforms: "outbox",
          "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
          "transforms.outbox.predicate": "isCanonicalEvents",
          "transforms.outbox.table.field.event.id": "event_id",
          "transforms.outbox.table.field.event.key": "partition_key",
          "transforms.outbox.table.field.event.type": "event_name",
          "transforms.outbox.table.field.event.payload": "event_envelope_kafka",
          "transforms.outbox.table.field.event.timestamp": "recorded_at_kafka",
          "transforms.outbox.route.by.field": "topic_route",
          "transforms.outbox.route.topic.regex": "(.*)",
          "transforms.outbox.route.topic.replacement": "$1.events.v1",
          "transforms.outbox.table.expand.json.payload": "false",
          "transforms.outbox.table.op.invalid.behavior": "fatal",
          "transforms.outbox.table.fields.additional.placement":
            "event_id:header:id,event_name:header:type,envelope_sha256:header:envelopeHash,namespace:header:namespace,aggregate_type:header:aggregateType,stream_revision:header:streamRevision",
        }),
      },
    );
    if (!response.ok)
      throw new Error(
        `recovery connector creation failed: ${await response.text()}`,
      );
    await this.waitForConnector(name);
    return name;
  }

  async deleteConnector(name: string): Promise<void> {
    const response = await fetch(`${this.connectUrl}/connectors/${name}`, {
      method: "DELETE",
    });
    if (!response.ok && response.status !== 404)
      throw new Error(`connector deletion failed: ${await response.text()}`);
  }

  async waitForConnector(name: string): Promise<void> {
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const response = await fetch(
        `${this.connectUrl}/connectors/${name}/status`,
      );
      if (response.ok) {
        const status = (await response.json()) as {
          connector?: { state?: string };
          tasks?: { state?: string }[];
        };
        if (
          status.connector?.state === "RUNNING" &&
          status.tasks?.length === 1 &&
          status.tasks[0]?.state === "RUNNING"
        )
          return;
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error(`connector ${name} did not become RUNNING`);
  }

  /**
   * Wait until the live source task is running, attached to its replication
   * slot, and has durably advanced through the supplied WAL position.
   */
  async waitForLiveCdcCaughtUp(requiredLsn: string): Promise<void> {
    const deadline = Date.now() + 60_000;
    let lastStatus: unknown;
    let lastSlot: unknown;
    while (Date.now() < deadline) {
      try {
        const response = await fetch(
          `${this.connectUrl}/connectors/event-store-live/status`,
        );
        if (response.ok) lastStatus = await response.json();
        const status = lastStatus as {
          connector?: { state?: string };
          tasks?: { state?: string }[];
        };
        const pool = new Pool({ connectionString: this.databaseUrl });
        try {
          const slot = await pool.query<{
            active: boolean;
            confirmed_flush_lsn: string | null;
            caught_up: boolean;
          }>(
            `SELECT active, confirmed_flush_lsn::text,
                    confirmed_flush_lsn IS NOT NULL
                      AND pg_wal_lsn_diff(confirmed_flush_lsn, $1::pg_lsn) >= 0 AS caught_up
               FROM pg_replication_slots
              WHERE slot_name='event_store_live'`,
            [requiredLsn],
          );
          lastSlot = slot.rows[0] ?? null;
          if (
            status.connector?.state === "RUNNING" &&
            status.tasks?.length === 1 &&
            status.tasks[0]?.state === "RUNNING" &&
            slot.rows[0]?.active === true &&
            slot.rows[0]?.caught_up === true
          )
            return;
        } finally {
          await pool.end();
        }
      } catch {
        // Connect can briefly refuse its status endpoint while recovering.
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error(
      `live CDC did not catch up to ${requiredLsn}: ${JSON.stringify({ lastStatus, lastSlot })}`,
    );
  }

  /** Appends a test-only marker and waits until live CDC has flushed past it. */
  async appendLiveCdcBarrier(requestId = uuidv7()): Promise<{
    requestId: string;
    eventId: string;
    lsn: string;
  }> {
    const aggregateId = uuidv7();
    const pool = new Pool({ connectionString: this.databaseUrl });
    try {
      const appended = await pool.query<{
        append_v1: { events: { eventId: string }[] };
      }>(
        "SELECT event_store.append_v1($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb)",
        [
          "cdc-test-barrier",
          "orders",
          "Barrier",
          aggregateId,
          requestId,
          "no_stream",
          null,
          JSON.stringify([
            {
              eventName: "cdc.ready",
              schemaVersion: 1,
              occurredAt: "2026-08-04T10:12:18.120Z",
              payload: {},
            },
          ]),
          JSON.stringify({
            correlationId: requestId,
            causationId: null,
            actor: { kind: "system", subjectRef: "cdc-test-barrier" },
          }),
        ],
      );
      const eventId = appended.rows[0]?.append_v1.events[0]?.eventId;
      if (eventId === undefined)
        throw new Error("CDC barrier append returned no event");
      const lsn = await pool.query<{ lsn: string }>(
        "SELECT pg_current_wal_lsn()::text AS lsn",
      );
      const value = lsn.rows[0]?.lsn;
      if (value === undefined)
        throw new Error("could not read CDC barrier WAL LSN");
      await this.waitForLiveCdcCaughtUp(value);
      return { requestId, eventId, lsn: value };
    } finally {
      await pool.end();
    }
  }

  private async waitForLiveSlotActive(): Promise<void> {
    const deadline = Date.now() + 60_000;
    while (Date.now() < deadline) {
      const pool = new Pool({ connectionString: this.databaseUrl });
      try {
        const slot = await pool.query<{ active: boolean }>(
          "SELECT active FROM pg_replication_slots WHERE slot_name='event_store_live'",
        );
        if (slot.rows[0]?.active === true) return;
      } finally {
        await pool.end();
      }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    throw new Error(
      "event_store_live did not become active after Connect started",
    );
  }

  kafkaBroker(): string {
    if (this.#kafka === undefined) throw new Error("CDC stack is not started");
    return `${this.#kafka.getHost()}:${this.#kafka.getMappedPort(9092)}`;
  }

  async cdcDiagnostic(): Promise<unknown> {
    const status = await fetch(
      `${this.connectUrl}/connectors/event-store-live/status`,
    ).then((result) => result.json());
    const pool = new Pool({ connectionString: this.databaseUrl });
    try {
      const slot = await pool.query(
        "SELECT active, confirmed_flush_lsn, invalidation_reason FROM pg_replication_slots WHERE slot_name='event_store_live'",
      );
      return { status, slot: slot.rows[0] ?? null };
    } finally {
      await pool.end();
    }
  }

  async setPostgresConnectEnabled(enabled: boolean): Promise<void> {
    if (this.#postgresConnectProxy === undefined)
      throw new Error("Postgres-to-Connect Toxiproxy is not configured");
    await this.#postgresConnectProxy.setEnabled(enabled);
  }

  async setConsumerPostgresEnabled(enabled: boolean): Promise<void> {
    if (this.#consumerPostgresProxy === undefined)
      throw new Error("consumer-to-PostgreSQL Toxiproxy is not configured");
    await this.#consumerPostgresProxy.setEnabled(enabled);
  }

  async addPostgresConnectLatency(
    milliseconds: number,
  ): Promise<TPClient.Toxic<TPClient.Latency>> {
    if (!Number.isInteger(milliseconds) || milliseconds < 0)
      throw new TypeError("milliseconds must be a non-negative integer");
    if (this.#postgresConnectProxy === undefined)
      throw new Error("Postgres-to-Connect Toxiproxy is not configured");
    return this.#postgresConnectProxy.instance.addToxic({
      name: `pg-connect-latency-${milliseconds}`,
      type: "latency",
      stream: "downstream",
      toxicity: 1,
      attributes: { latency: milliseconds, jitter: 0 },
    });
  }

  async addPostgresConnectBandwidthLimit(
    kilobytesPerSecond: number,
  ): Promise<TPClient.Toxic<TPClient.Bandwidth>> {
    if (!Number.isInteger(kilobytesPerSecond) || kilobytesPerSecond <= 0)
      throw new TypeError("kilobytesPerSecond must be a positive integer");
    if (this.#postgresConnectProxy === undefined)
      throw new Error("Postgres-to-Connect Toxiproxy is not configured");
    return this.#postgresConnectProxy.instance.addToxic({
      name: `pg-connect-bandwidth-${kilobytesPerSecond}`,
      type: "bandwidth",
      stream: "downstream",
      toxicity: 1,
      attributes: { rate: kilobytesPerSecond },
    });
  }

  async setConnectKafkaEnabled(enabled: boolean): Promise<void> {
    if (this.#connectKafkaProxy === undefined)
      throw new Error("Connect-to-Kafka Toxiproxy is not configured");
    await this.#connectKafkaProxy.setEnabled(enabled);
  }

  async addConnectKafkaLatency(
    milliseconds: number,
  ): Promise<TPClient.Toxic<TPClient.Latency>> {
    if (!Number.isInteger(milliseconds) || milliseconds < 0)
      throw new TypeError("milliseconds must be a non-negative integer");
    if (this.#connectKafkaProxy === undefined)
      throw new Error("Connect-to-Kafka Toxiproxy is not configured");
    return this.#connectKafkaProxy.instance.addToxic({
      name: `connect-kafka-response-latency-${milliseconds}`,
      type: "latency",
      stream: "downstream",
      toxicity: 1,
      attributes: { latency: milliseconds, jitter: 0 },
    });
  }

  async setConnectPacketLoss(percent: 1 | 5 | 0): Promise<void> {
    if (this.#connect === undefined) throw new Error("Connect is not running");
    const command =
      percent === 0
        ? "tc qdisc del dev eth0 root 2>/dev/null || true"
        : `tc qdisc replace dev eth0 root netem loss ${percent}%`;
    const result = await this.#connect.exec(["bash", "-ceu", command], {
      user: "root",
    });
    if (result.exitCode !== 0)
      throw new Error(`could not set Connect packet loss: ${result.stderr}`);
  }

  async stopConnect(): Promise<void> {
    await this.#connect?.stop();
    this.#connect = undefined;
  }

  /**
   * Terminates the worker without a graceful drain. This is deliberately a
   * test-only primitive for validating WAL replay across a process crash.
   */
  async crashConnect(): Promise<void> {
    if (this.#connect === undefined) throw new Error("Connect is not running");
    await this.#connect.stop({ timeout: 0 });
    this.#connect = undefined;
  }

  async restartKafka(): Promise<void> {
    if (this.#kafka === undefined) throw new Error("Kafka is not running");
    await this.#kafka.restart({ timeout: 0 });
  }

  async restartConnect(): Promise<void> {
    await this.stopConnect();
    await this.startConnect();
  }

  async pool(): Promise<Pool> {
    return new Pool({ connectionString: this.databaseUrl });
  }

  async stop(): Promise<void> {
    await this.#connect?.stop();
    await this.#kafka?.stop();
    await this.#toxiproxy?.stop();
    await this.#postgres?.stop();
    await this.#network?.stop();
  }
}
