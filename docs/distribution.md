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

The test runs the normal TypeScript build, then `npm pack --ignore-scripts`
against each **actual manifest**. It validates private/version/export/file
metadata and installs the seven tarballs into a temporary non-workspace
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
npm run build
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
and dependency review, and a tested publishing process. The event store's
online generation cutover, capacity/failure limits, and application-specific
authorization are unrelated to the package format; they do not become
production-ready merely because the libraries can be installed.
