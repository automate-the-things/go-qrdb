# Module run-time surface

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

Module registration closes when a node is built. This row adds one more path: a surface inside the reserved plugin namespaces can be added and removed while the node serves, under the same permission declaration, registry and default-deny assertion as a built-in surface. Nothing outside the reserved namespaces can be registered at run time.

## Acceptance

Methods, routes and MCP tools are added and removed under a reserved namespace while the node serves, each with a declared permission, recorded in the same registry and covered by the same default-deny assertion; a registration outside the namespace is refused. The reserved namespaces are REST `/api/v1/ext/`, the gRPC package prefix `ext.` and the MCP tool prefix `ext_`; registration at build time is unchanged and closes when the node is built. Seam: go-quicbaas `plugin-host` mounts and unmounts a plugin's surface through it.

Acceptance: on a serving node a test mounts a method, a route and an MCP tool under the reserved namespaces, a caller without the declared permission is refused on each, the default-deny assertion covers them, unmounting removes them from the registry and the next call is refused, and a run-time registration outside the namespaces is refused with a typed error.
