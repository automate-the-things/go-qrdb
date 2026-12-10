# Tag-scoped CI passes

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Which tag test passes a pull request runs. A pass compiled under a build tag runs only when a file that the tag selects changed; the map from files to tags is generated from the build constraints, not written by hand. The merge group runs every pass, so `main` is always proven under every tag.

## Acceptance

A tag pass (`test-tags`, FTS, SQL, vector, etcd, timeseries) runs on a pull request only when a file built under that tag changed, by a generated map; the merge group runs every pass.

Acceptance: a pull request that changes no tagged file runs no tag pass, one that changes a file built only under `qrdb_vector` runs the vector pass and no other, a stale generated map fails the build, and the merge group runs every pass.
