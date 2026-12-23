# AGENTS.md

This file tells contributors and coding assistants how `dapr/components-contrib`
is laid out and which commands to run. It links to the existing docs rather than
repeating them.

`components-contrib` holds the components the Dapr runtime
([dapr/dapr](https://github.com/dapr/dapr)) loads: state stores, pub/sub brokers,
bindings, secret stores and so on. Everything is written in Go. The Go version
comes from the `go` directive in [`go.mod`](go.mod).

## Repository layout

Each building block has a top-level folder. The folders scanned for components
are listed in [`.build-tools/component-folders.yaml`](.build-tools/component-folders.yaml):

| Folder | Building block |
|--------|----------------|
| `bindings/` | Input and output bindings |
| `state/` | State stores |
| `pubsub/` | Pub/sub brokers |
| `secretstores/` | Secret stores |
| `configuration/` | Configuration stores |
| `lock/` | Distributed lock |
| `crypto/` | Cryptography providers |
| `conversation/` | LLM conversation providers |
| `middleware/http/` | HTTP middleware |
| `nameresolution/` | Name resolution |
| `binarystore/`, `search/`, `vector/` | Binary store, search and vector providers |

- A component lives in `<building-block>/<provider>/`, or
  `<building-block>/<cloud>/<service>/` for cloud services (for example
  `state/redis/` or `state/azure/cosmosdb/`). The folder holds the Go code, its
  unit tests (`*_test.go`) and a `metadata.yaml` describing the component and
  its metadata fields. `metadata.yaml` is validated against
  [`component-metadata-schema.json`](component-metadata-schema.json).
- The root folder of each building block (for example `state/`) defines the Go
  interface the components implement.
- `common/` holds code shared by several components: authentication helpers
  (`common/authentication/`), cloud SDK helpers (`common/aws/`), shared client
  code (`common/component/kafka/`, `common/component/redis/`,
  `common/component/sql/`, ...) and general utilities.
- `metadata/` holds the shared metadata parsing helpers, and `health/` the
  health-check interface.
- `.build-tools/` is a separate Go module with the CLI behind the
  metadata Make targets.
- `tests/` holds the tests that run against real services:
  - `tests/conformance/`: conformance test suites, configured in `tests/config/`.
  - `tests/certification/`: certification tests. **This is a separate Go module**
    ([`tests/certification/go.mod`](tests/certification/go.mod)).
  - `tests/e2e/` holds end-to-end tests with their own Go modules, and
    `tests/utils/` holds shared test helpers.
- `.github/infrastructure/` contains the `docker-compose-*.yml` files used to
  start services for tests. `.github/scripts/` contains the CI scripts, including
  `test-info.mjs`, which lists every conformance and certification test that CI runs.

There are other Go modules too, such as the WASM test fixtures under `bindings/wasm/testdata/` and
`middleware/http/wasm/`. To list them all, run `find . -name go.mod`.

## Build and checks

The Makefile assumes a POSIX shell (`bash`, `find`, `grep`). On Windows, use
WSL or Git Bash. Run these commands from the repo root:

| Command | What it does |
|---------|--------------|
| `make test` | Runs all unit tests in the root module (`go test ./... -tags metadata`). |
| `make lint` | Runs `golangci-lint` using [`.golangci.yml`](.golangci.yml). Fails if the linter isn't installed or its version differs from `GOLANGCI_LINT_VER` in [`.github/workflows/components-contrib.yml`](.github/workflows/components-contrib.yml) (currently `v2.10.1`). Set `LINT_BASE=origin/main` to lint only your changes. |
| `make modtidy-all` | Runs `go mod tidy` in every Go module in the repo. Run it after you change dependencies. |
| `make check-mod-diff` | Fails if any `go.mod`/`go.sum` has uncommitted changes. CI runs it after `modtidy-all`. |
| `make check-component-metadata` | Builds a temporary analyzer and checks that every component's `metadata.yaml` matches its Go metadata struct. Needs network access. |
| `make bundle-component-metadata` | Writes every `metadata.yaml` into `component-metadata-bundle.json` at the repo root. |
| `make prettier-check` | Checks formatting of the JS/TS/JSON files with Prettier (`npx`, so Node.js is needed). Run `make prettier-format` to fix them. |

To install the linter version that CI uses:

```bash
go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.10.1
```

To run the unit tests for a single component, use `go test`:

```bash
go test -tags metadata ./state/redis/...
```

## Tests

There are three kinds of tests:

1. **Unit tests** sit next to the code (`state/redis/redis_test.go`). They
   don't need any external service and `make test` runs them. Every code
   change needs unit tests.
2. **Conformance tests** (`tests/conformance/`, build tag `conftests`) run the
   same suite for every component of a building block against a real service.
   The component definitions and the `tests.yml` for each building block live in
   `tests/config/<building-block>/`. To run all of them, use `make conf-tests`.
   That only passes when every backing service is up, so usually you run one
   component:

   ```bash
   docker compose -f .github/infrastructure/docker-compose-redis7.yml -p redis up -d
   go test -v -tags=conftests -count=1 ./tests/conformance -run="TestStateConformance/redis.v7"
   docker compose -f .github/infrastructure/docker-compose-redis7.yml -p redis down
   ```

   The name after the `/` is the `component` entry in `tests/config/<building-block>/tests.yml`.
   For details and the conversation-specific `-run` pattern, see
   [`tests/conformance/README.md`](tests/conformance/README.md).
3. **Certification tests** (`tests/certification/<building-block>/<provider>/`)
   run a full Dapr sidecar with the component and test behaviour such as
   reconnects and retries. They live in their own Go module, so run them from
   the test folder:

   ```bash
   cd tests/certification/state/redis
   go test -v -tags=certtests -count=1 .
   ```

   Most certification tests start their own containers from a
   `docker-compose.yml` in the test folder, so Docker must be running.

### Services and credentials

- Services that run in containers (Redis, Kafka, PostgreSQL, MySQL, RabbitMQ,
  MQTT brokers, ...) have a `.github/infrastructure/docker-compose-<name>.yml`.
  [`test-info.mjs`](.github/scripts/test-info.mjs) shows which file each test
  uses: `docker-compose.sh <file> [project]` maps to
  `docker compose -f .github/infrastructure/docker-compose-<file>.yml -p <project> up -d`.
- In `test-info.mjs`, tests marked `requiredSecrets`, `requireAWSCredentials`,
  `requireGCPCredentials`, `requireCloudflareCredentials` or `requireTerraform`
  run against a real cloud account (Azure, AWS, GCP, Cloudflare, ...). **These
  need cloud credentials and can't run locally without your own account.** CI runs
  them on a schedule with the maintainers' secrets. For Azure, see
  [`.github/infrastructure/conformance/azure/README.md`](.github/infrastructure/conformance/azure/README.md).
- If you add a conformance or certification test, also register it in
  `test-info.mjs` so CI runs it.

## Adding a component

Follow [`docs/developing-component.md`](docs/developing-component.md). It covers
choosing a reference component, unit and conformance tests, validating with a
local `daprd` build, and versioning (`v2` subfolders). A new component also
needs a `metadata.yaml` that passes `make check-component-metadata`.

## Contributing

- See [`CONTRIBUTING.md`](CONTRIBUTING.md) for the issue and pull request workflow.
  Open an issue before you open a PR.
- **Every commit must be signed off** under the
  [Developer Certificate of Origin](CONTRIBUTING.md#developer-certificate-of-origin-signing-your-work):
  `git commit -s -m "..."`. The DCO check blocks merging without it.
- Fill in the [pull request template](.github/pull_request_template.md) and
  reference the issue. User-facing changes also need a PR in
  [dapr/docs](https://github.com/dapr/docs).
- Commit and PR titles usually look like `fix(<building-block>/<provider>): ...`
  or `<building-block>.<provider>: ...`.
- Before you push, run `make lint`, `make test`, and, if dependencies changed,
  `make modtidy-all` followed by `make check-mod-diff`.
