# Components Contrib - Developer Guide

## Project Context

This repository holds the building-block components that dapr core loads at
runtime: state stores, pub/sub, bindings, secret stores, configuration and
crypto providers, name resolution, middleware, locks, and related packages.
It is written in Go (see `go.mod` for the current toolchain version) and is
consumed by [dapr/dapr](https://github.com/dapr/dapr), not built standalone.

## Repository Layout

- Top-level directories are component kinds: `bindings/`, `state/`,
  `pubsub/`, `secretstores/`, `configuration/`, `crypto/`, `lock/`,
  `middleware/`, `nameresolution/`, `conversation/`, plus support trees
  (`common/`, `contenttype/`, `metadata/`, `health/`, `binarystore/`,
  `search/`, `vector/`).
- Each component lives in its own subdirectory with the implementation, a
  `*_test.go` file, and a `metadata.yaml` manifest
  (schemaVersion v1, type, name, version, status, urls, and the metadata
  properties the component accepts). Example: `state/aerospike/metadata.yaml`.
- `tests/` holds the conformance, certification, e2e, and config test trees.
- Go modules: the repository root, and `.build-tools/` (build tooling).
  The `go.mod` files under `bindings/wasm/testdata/` are test fixtures, not
  modules you need to build.

## Quick Commands

- **Setup**: Go per `go.mod`; `make compile-build-tools` when build tooling
  is needed.
- **Unit tests**: `make test`
- **Before commit (CI enforces all of these)**:
  - `make lint` (downloads the pinned golangci-lint; the version comes from
    `GH_LINT_VERSION` in `.github/workflows/components-contrib.yml`)
  - `make modtidy-all && make check-mod-diff` (a dirty go.mod/go.sum fails CI)
  - `make check-component-metadata && make check-component-metadata-schema-diff`
    (regenerate with `make component-metadata-schema` if component metadata
    changed)
  - `make prettier-check` for Markdown formatting
- **Conformance**: `tests/conformance/` runs per component through the matrix
  generated in `.github/workflows/conformance.yml`.
- **Certification**: `tests/certification/` runs against real cloud services
  for stable components; it is dispatched separately (see
  `.github/workflows/certification.yml`) and reports results as PR comments.

## Component Conventions

- Read `docs/developing-component.md` before writing a component. It covers
  prerequisites, cloning dapr core next to this repository for validation,
  the init/register flow, unit testing, linting, and how to validate a new
  component against dapr core.
- A new version of an existing component goes in a new subdirectory
  (see "Version 2 and beyond" in the developing-component guide).
- Every component must have a `metadata.yaml`; CI checks that the generated
  component metadata and schema stay in sync.

## PR Expectations

- Every commit must be signed off (`git commit -s`); the DCO bot blocks
  merges without a `Signed-off-by` line matching the author.
- Expect a maintainer review within a few days; opening a work-in-progress
  PR early is encouraged by `CONTRIBUTING.md`.
- Keep unit tests free of external service calls: anything needing a real
  service belongs in conformance or certification tests.
