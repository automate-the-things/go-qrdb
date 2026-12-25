# TypeScript SDK — CLI

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

The SDK adds no `qrdb` command. It is built and tested with npm scripts and
Make targets.

## npm scripts

Run them in `sdk/typescript`, after `npm ci`.

| Command | Does |
|---|---|
| `npm run build` | compiles `src/` to `dist/` with `tsc` |
| `npm run clean` | deletes `dist/` |
| `npm test` | type-checks the tests, then runs Vitest once |
| `npm run test:watch` | runs Vitest and reruns it on changes |

`npm pack` builds the package first.

## Make targets

Run them in the repository root.

| Command | Does |
|---|---|
| `make install-sdk` | runs `npm install` |
| `make build-sdk` | installs, then builds |
| `make test-typescript` | runs `npm ci`, the type check, the tests and the build |
| `make release-sdk-pack` | packs `go-qrdb-sdk-<version>.tgz` and its `.sha256` file |

## Parity

`make integration-test-typescript-sdk` runs no test. The SDK has no `qrdb`
command to compare across transports
([engineering.md](engineering.md#test-strategy)).
