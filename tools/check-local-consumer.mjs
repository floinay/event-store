// Local compatibility smoke only. Never publishes or changes package manifests.
import { spawnSync } from "node:child_process";
import {
  cpSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, URL } from "node:url";
import process from "node:process";

const root = fileURLToPath(new URL("../", import.meta.url));
const temporary = mkdtempSync(join(tmpdir(), "event-store-local-consumer-"));
const version = "0.0.0-local-smoke";
const tarballs = join(temporary, "tarballs");
const consumer = join(temporary, "consumer");
const npm = process.env.npm_execpath;
const run = (program, args, cwd) => {
  const result = spawnSync(program, args, {
    cwd,
    stdio: "inherit",
    env: { ...process.env, npm_config_ignore_scripts: "true" },
  });
  if (result.error) throw result.error;
  if (result.status !== 0)
    throw new Error(`${program} failed (${result.status ?? result.signal})`);
};
const npmRun = (args, cwd) =>
  npm ? run(process.execPath, [npm, ...args], cwd) : run("npm", args, cwd);
try {
  mkdirSync(tarballs);
  mkdirSync(consumer);
  for (const name of ["contracts", "aggregate-sdk", "row-replica"]) {
    const original = join(root, "packages", name),
      stage = join(temporary, name);
    mkdirSync(join(stage, "dist"), { recursive: true });
    for (const file of readdirSync(join(original, "dist"))) {
      if (/\.(?:js|d\.ts)$/.test(file))
        cpSync(join(original, "dist", file), join(stage, "dist", file));
    }
    const manifest = JSON.parse(
      readFileSync(join(original, "package.json"), "utf8"),
    );
    // These fake versions exist only in isolated smoke artifacts and are never
    // written into the source tree or interpreted as release metadata.
    manifest.version = version;
    manifest.private = true;
    manifest.exports = {
      types: "./dist/index.d.ts",
      default: "./dist/index.js",
    };
    manifest.files = ["dist"];
    if (manifest.dependencies?.["@event-store/contracts"])
      manifest.dependencies["@event-store/contracts"] = version;
    writeFileSync(
      join(stage, "package.json"),
      JSON.stringify(manifest, null, 2),
    );
    npmRun(
      ["pack", "--ignore-scripts", "--pack-destination", tarballs, "--json"],
      stage,
    );
  }
  // The lockfile-resolved transitive dependencies and Node type packages are
  // supplied as local tarballs too, so the consumer install needs no registry.
  for (const name of ["zod", "@types/node", "undici-types"]) {
    npmRun(
      ["pack", "--ignore-scripts", "--pack-destination", tarballs, "--json"],
      join(root, "node_modules", name),
    );
  }
  writeFileSync(
    join(consumer, "package.json"),
    JSON.stringify({
      name: "event-store-private-tarball-smoke",
      version: "0.0.0",
      private: true,
      type: "module",
    }),
  );
  writeFileSync(
    join(consumer, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: {
        module: "NodeNext",
        moduleResolution: "NodeNext",
        target: "ES2022",
        lib: ["ES2023", "DOM"],
        strict: true,
        noEmit: true,
        types: ["node"],
        skipLibCheck: true,
      },
      include: ["smoke.mts"],
    }),
  );
  writeFileSync(
    join(consumer, "smoke.mts"),
    `import { strict as assert } from "node:assert";
import { createVersionedAggregate } from "@event-store/aggregate-sdk";
import { uuidv7 } from "@event-store/contracts";
import { RowReplica, MemoryReplicaStorage } from "@event-store/row-replica";
const stream={namespace:"catalog",aggregateType:"Document",aggregateId:uuidv7()};
const aggregate=createVersionedAggregate(stream,(raw:unknown)=>{if(typeof raw!=="object"||raw===null||!("title" in raw)||typeof raw.title!=="string")throw new Error("invalid document");return {title:raw.title};});
const first=aggregate.prepare(aggregate.load([]),{type:"open-draft",source:{kind:"initial",content:{title:"Synthetic document"}}},"2026-01-01T00:00:00.000Z");
assert.equal(first.kind,"append");
const replica=new RowReplica(new MemoryReplicaStorage());
const principal=await replica.openPrincipal("synthetic-principal");
const binding=await principal.openBinding("catalog",{scope:"synthetic-scope",generation:"one"});
const stage=await binding.beginSnapshot({snapshotId:"snapshot",cursor:"zero",revision:"0",scope:"synthetic-scope",generation:"one",rows:[]});
await binding.activateSnapshot(stage.slot,{cursor:"zero",revision:"0"});
await binding.applyLiveChanges([{kind:"upsert",entityId:"doc",revision:"1",cursor:"one",state:{title:"Synthetic document"}}]);
assert.equal((await binding.readPage({limit:10})).rows[0]?.entityId,"doc");
console.log("local private tarball consumer: public imports, typecheck and runtime passed");\n`,
  );
  npmRun(
    [
      "install",
      "--offline",
      "--ignore-scripts",
      "--no-audit",
      "--no-fund",
      ...readdirSync(tarballs)
        .filter((file) => file.endsWith(".tgz"))
        .map((file) => join(tarballs, file)),
    ],
    consumer,
  );
  run(
    process.execPath,
    [
      join(root, "node_modules", "typescript", "bin", "tsc"),
      "-p",
      "tsconfig.json",
    ],
    consumer,
  );
  run(process.execPath, ["smoke.mts"], consumer);
  npmRun(["ls", "--depth=0"], consumer);
} finally {
  rmSync(temporary, { recursive: true, force: true });
}
