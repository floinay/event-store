# Private distribution preview

The seven reusable libraries now have a common **0.1.0-alpha.0** package
version. This is an internal, installable tarball preview: neither the
namespace nor the release/version policy is approved for npm publication.
All seven packages remain `private: true`. Existing service and operating
tools are deliberately not advertised as library packages.

| Package                           | Environment               | Responsibility                                      |
| --------------------------------- | ------------------------- | --------------------------------------------------- |
| `@event-store/contracts`          | Node                      | Canonical event validation and identities           |
| `@event-store/aggregate-sdk`      | Node                      | Typed aggregate and version lifecycle               |
| `@event-store/kafka-envelope`     | Node                      | Canonical Kafka record envelope                     |
| `@event-store/postgres-store`     | Node                      | Event append/read and durable concurrency           |
| `@event-store/upcasting`          | Node-compatible           | Stored payload schema evolution                     |
| `@event-store/projection-runtime` | Node                      | Projection transactions, Kafka, backfills, row feed |
| `@event-store/row-replica`        | Browser / Node-compatible | Durable client replica and grouped stream           |

The package root resolves compiled JavaScript and compiled `.d.ts` declarations;
it does not resolve workspace TypeScript source. Each package includes only
the build outputs and their original source maps/source for debugging, with
no workspace node modules, credentials or TypeScript build metadata. Internal
library dependencies pin the same version. Packages that expose Node/pg
types include their declaration dependencies as production dependencies. The
server runtime retains its existing Kafka native dependency and requires
the normal native package installation. No bundler/transpiler is needed
for consumers of the built JavaScript.

## Acceptance gate

```sh
npm ci
npm run test:local-consumer
```

The test forces the TypeScript composite rebuild, then runs
`npm pack --ignore-scripts` against each **actual manifest**. It compares
packed file paths against the current source/expected build outputs,
including both kinds of source maps. Missing or orphan generated files
fail the smoke; it does not delete a developer’s existing outputs. Use a
clean checkout if old generated files remain. It validates
private/version/export metadata, prints SHA-256 of the exact tarballs,
and installs them into a temporary non-workspace
consumer with the ordinary third-party dependencies (including the
Kafka native package install script). It checks that the packages are
not workspace symlinks and verifies the complete dependency tree via
`npm ls --all`.

Two consumers compile in strict NodeNext mode with **skipLibCheck disabled**:
the server consumer exercises aggregate command preparation, canonical
event/envelope roundtrip, upcasting, typed projection dispatch, construction
of the PostgreSQL API and loading of the native Kafka integration; the
replica consumer uses only browser/DOM types (no Node ambient types) and
applies a real snapshot and live mutation in its memory implementation.
The emitted consumer JavaScript executes from that temporary installation.
The smoke creates and removes only its own fixture directory. The native
Kafka module is loaded but no brokerage or SQL operation occurs; PostgreSQL,
Kafka delivery, IndexedDB and browser guarantees remain covered by the
separate integration suites. This is consumer API/distribution acceptance,
not a production benchmark.

The smoke is now a normal CI check on PRs and main. Dependency resolution
uses the npm registry/cache: setting `EVENT_STORE_CONSUMER_OFFLINE=1` passes
npm's registry-offline flag and requires populated metadata/tarball caches.
It does **not** guarantee network isolation for dependency install scripts;
the Kafka installer may still need its platform-native binary. A clean
native consumer can resolve compatible transitive versions different from
the repository's development lockfile.

## Manual preview build (no publication)

To prepare local tarballs, run the workspace build and then pack into a
directory outside the source checkout:

```sh
npm run test:local-consumer
mkdir -p /tmp/event-store-private-preview
for package in packages/*; do
  (cd "$package" && npm pack --ignore-scripts --pack-destination /tmp/event-store-private-preview)
done
```

Install the complete tarball set together in a separate consumer rather
than resolving unpublished internal scopes from a registry. The preview
target is Node 24 (the repository CI is pinned to 24.18.0); browser
compatibility of the row replica remains separate from npm's toolchain
requirements. PostgreSQL migration, grants, CDC and Kafka provisioning are
application/operator concerns, not package installation side effects.

## Release boundary

No npm publish, dist-tag, release or production deployment is part of
this preview. A public distribution still needs an explicit license and
namespace ownership decision, a compatibility/versioning policy, a security
and dependency review, a frozen consumer lockfile and transitive SBOM
(including the native runtime binary), tested publishing process and
retained artifact SHA-256/provenance. This preview permits a new consumer
to resolve compatible registry dependencies: it is not a frozen,
network-isolated or reproducible public release artifact. The event store's
online generation cutover, capacity/failure limits, and application-specific
authorization are unrelated to the package format; they do not become
production-ready merely because the libraries can be installed.

## Dependency audit (30 December 2026)

The locked production graph on the merged baseline reported six vulnerable
packages: four high severity and two moderate. The focused follow-up updates
only compatible versions, without changing the Kafka native dependency:

| Dependency    | Baseline | Candidate | Reason                                                                                                                                                               |
| ------------- | -------- | --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| zod           | 4.4.3    | 4.6.7     | [Oversized collection memory exhaustion](https://github.com/advisories/GHSA-mrhx-c7xc-m3w5); runtime validation                                                      |
| @grpc/grpc-js | 1.14.4   | 1.14.7    | [Unauthorized certificate reported by getAuthContext](https://github.com/advisories/GHSA-m9gg-hp2v-232j); service selects critical traffic using certificate subject |
| js-yaml       | 4.3.1    | 4.3.3     | [Merge-key CPU exhaustion](https://github.com/advisories/GHSA-2883-xcg3-v3hh); transitive                                                                            |
| protobufjs    | 7.6.5    | 7.6.6     | [Recursion during Any conversion](https://github.com/advisories/GHSA-vr58-973w-rrxh); runtime protobuf decoder dependency                                            |
| semver        | 7.8.5    | 7.8.6     | [ReDoS in range parsing](https://github.com/advisories/GHSA-rfgr-cjwv-66j6); transitive                                                                              |
| tar           | 7.5.22   | unchanged | [High-severity extraction containment advisory](https://github.com/advisories/GHSA-mhqm-9wj8-w7r4) and additional advisories                                         |

`npm audit --omit=dev --json` against the candidate lock reports only
one high package-level finding (`tar`, 34 advisory entries at check time),
down from six. It still exits unsuccessfully. Both Kafka 1.10.0 and the
then-current 1.11.1 require `tar ^7.5.16`; the latest node-pre-gyp 2.0.3
requires `tar ^7.4.0`. The advisory range includes all of v7; a patched
v8 is outside these declared ranges. The native installer imports tar to
extract the downloaded binary. No Event Store runtime path for arbitrary
user tar extraction was found in source review, but an install-time
dependency is still a supply-chain exposure and remains in the production
audit graph. No major override or audit suppression is made.

The preview is not security-certified and must not be published while
this gate is unresolved. A compatible upstream native installer/Kafka
release, or separately reviewed and tested dependency replacement, is
required. Verify real native installation and PostgreSQL/Kafka suites on
the supported platforms. The scan describes the date and exact development
lock; external consumer transitive resolutions and future advisories can
differ.
