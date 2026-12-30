// Build and test the actual private workspace tarballs. Never publishes.
import { spawnSync } from "node:child_process";
import console from "node:console";
import { createHash } from "node:crypto";
import {
  cpSync,
  lstatSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  realpathSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath, URL } from "node:url";
import process from "node:process";

const root = fileURLToPath(new URL("../", import.meta.url));
const temporary = mkdtempSync(join(tmpdir(), "event-store-local-consumer-"));
const tarballs = join(temporary, "tarballs");
const consumer = join(temporary, "consumer");
const packageNames = [
  "contracts",
  "aggregate-sdk",
  "kafka-envelope",
  "postgres-store",
  "upcasting",
  "projection-runtime",
  "row-replica",
];
const npm = process.env.npm_execpath;

const readJson = (path) => JSON.parse(readFileSync(path, "utf8"));
const writeJson = (path, value) =>
  writeFileSync(path, JSON.stringify(value, null, 2));
const run = (program, args, cwd, capture = false) => {
  const env = { ...process.env };
  delete env.NODE_PATH;
  const result = spawnSync(program, args, {
    cwd,
    stdio: capture ? ["ignore", "pipe", "inherit"] : "inherit",
    encoding: "utf8",
    env,
  });
  if (result.error) throw result.error;
  if (result.status !== 0)
    throw new Error(`${program} failed (${result.status ?? result.signal})`);
  return result.stdout;
};
const npmRun = (args, cwd, capture = false) =>
  npm
    ? run(process.execPath, [npm, ...args], cwd, capture)
    : run("npm", args, cwd, capture);

// Expected files are derived from the current TypeScript source, not from a
// possibly stale dist directory. Refuse orphan output instead of deleting
// files from a developer's working tree.
function expectedPackageFiles(original) {
  const expected = new Set(["package.json"]);
  function visit(directory, prefix = "") {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const relative = prefix + entry.name;
      if (entry.isSymbolicLink())
        throw new Error(`unexpected source symlink: ${relative}`);
      if (entry.isDirectory())
        visit(join(directory, entry.name), relative + "/");
      else if (entry.isFile() && relative.endsWith(".ts")) {
        expected.add("src/" + relative);
        if (!relative.endsWith(".d.ts")) {
          const stem = "dist/" + relative.slice(0, -3);
          for (const extension of [".js", ".js.map", ".d.ts", ".d.ts.map"])
            expected.add(stem + extension);
        }
      }
    }
  }
  visit(join(original, "src"));
  return expected;
}

const tsconfig = {
  module: "NodeNext",
  moduleResolution: "NodeNext",
  target: "ES2024",
  strict: true,
  noUncheckedIndexedAccess: true,
  exactOptionalPropertyTypes: true,
  verbatimModuleSyntax: true,
  skipLibCheck: false,
  outDir: "dist",
};

try {
  mkdirSync(tarballs);
  mkdirSync(consumer);
  const artifacts = [];
  const version = readJson(
    join(root, "packages", "contracts", "package.json"),
  ).version;
  for (const name of packageNames) {
    const original = join(root, "packages", name);
    const manifest = readJson(join(original, "package.json"));
    if (manifest.private !== true || !version || manifest.version !== version)
      throw new Error(`expected a lockstep private package version: ${name}`);
    for (const [dependency, range] of Object.entries(
      manifest.dependencies ?? {},
    ))
      if (dependency.startsWith("@event-store/") && range !== version)
        throw new Error(
          `unmatched internal package dependency: ${name} ${dependency}`,
        );
    const [artifact] = JSON.parse(
      npmRun(
        ["pack", "--ignore-scripts", "--pack-destination", tarballs, "--json"],
        original,
        true,
      ),
    );
    const expected = expectedPackageFiles(original);
    const actual = new Set(artifact.files.map(({ path }) => path));
    const missing = [...expected].filter((path) => !actual.has(path));
    const unexpected = [...actual].filter(
      (path) =>
        !expected.has(path) && !/^(?:README|LICENSE)(?:\..+)?$/.test(path),
    );
    if (
      artifact.name !== manifest.name ||
      artifact.version !== version ||
      missing.length ||
      unexpected.length
    )
      throw new Error(
        `unexpected distribution files or metadata: ${name}; missing=${missing.join(",")} unexpected=${unexpected.join(",")}. Rebuild from a clean checkout if old generated outputs remain.`,
      );
    const tarball = join(tarballs, artifact.filename);
    artifacts.push(tarball);
    const sha256 = createHash("sha256")
      .update(readFileSync(tarball))
      .digest("hex");
    console.log(
      `packed ${artifact.name}@${version}: ${artifact.size} bytes, sha256=${sha256}`,
    );
  }
  writeJson(join(consumer, "package.json"), {
    name: "event-store-private-tarball-smoke",
    version: "0.0.0",
    private: true,
    type: "module",
    dependencies: {
      pg: readJson(join(root, "packages", "postgres-store", "package.json"))
        .dependencies.pg,
      zod: readJson(join(root, "packages", "contracts", "package.json"))
        .dependencies.zod,
    },
  });
  npmRun(
    [
      "install",
      process.env.EVENT_STORE_CONSUMER_OFFLINE === "1"
        ? "--offline"
        : "--prefer-offline",
      // The pinned Kafka native dependency needs its normal install script.
      "--ignore-scripts=false",
      "--no-audit",
      "--no-fund",
      ...artifacts,
    ],
    consumer,
  );
  for (const name of packageNames) {
    const installed = join(consumer, "node_modules", "@event-store", name);
    const manifest = readJson(join(installed, "package.json"));
    if (
      lstatSync(installed).isSymbolicLink() ||
      realpathSync(installed) !==
        join(realpathSync(consumer), "node_modules", "@event-store", name) ||
      manifest.version !== version ||
      manifest.private !== true ||
      manifest.exports?.["."]?.types !== "./dist/index.d.ts" ||
      manifest.exports?.["."]?.import !== "./dist/index.js"
    )
      throw new Error(
        `consumer is not using the actual installed artifact: ${name}`,
      );
  }
  for (const kind of ["server", "browser"]) {
    cpSync(
      join(root, "tests", "fixtures", "consumer", `${kind}.mts`),
      join(consumer, `${kind}.mts`),
    );
    writeJson(join(consumer, "tsconfig.json"), {
      compilerOptions: {
        ...tsconfig,
        lib:
          kind === "browser" ? ["ES2024", "DOM", "DOM.Iterable"] : ["ES2024"],
        types: kind === "browser" ? [] : ["node"],
      },
      include: [`${kind}.mts`],
    });
    run(
      process.execPath,
      [
        join(root, "node_modules", "typescript", "bin", "tsc"),
        "-p",
        "tsconfig.json",
      ],
      consumer,
    );
    run(process.execPath, [join("dist", `${kind}.mjs`)], consumer);
  }
  npmRun(["ls", "--all", "--json"], consumer, true);
  console.log(
    "private distribution: seven actual tarballs, strict consumer typechecks, runtime and dependency tree passed",
  );
} finally {
  rmSync(temporary, { recursive: true, force: true });
}
