# Permission namespaces

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

The permission registry is process-global and filled at init. This row adds namespaces whose owner registers and removes permissions at run time, replicated like any stored record, so a plugin's permissions exist on every node while it is installed and nowhere after.

## Acceptance

A namespace owner registers and removes permissions under its prefix at run time, replicated to every node; a role may hold them, and a permission outside the owner's prefix is refused. The reserved prefix for plugins is the permission resource prefix `ext.`; built-in permissions stay registered at init and never fall inside it. Seam: go-quicbaas `plugin-manifest` registers the permissions a manifest declares, and `plugin-capabilities` grants them.

Acceptance: on a three-node cluster an owner registers a permission under its prefix, a role holding it is honoured on every node, removing it refuses it on every node, and a registration outside the owner's prefix, or a built-in permission inside `ext.`, is refused with a typed error.
