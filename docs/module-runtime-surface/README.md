# Module run-time surface

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-19
> Conflicts with this document are defects. Fix them here first.

## Scope

Module registration closes when a node is built, and a module is compiled Go. This row adds one more path: a service described by a protobuf descriptor set, whose implementation is outside the process, is added and removed while the node serves. It is served, authorized, rate limited and audited exactly as a compiled-in module is. Nothing outside the prefix a registration names can be registered at run time.

## Acceptance

A service is added and removed while the node serves, from a protobuf descriptor set and a forwarder that carries each call to an implementation outside the process. The host serves it on every transport from that set as it serves a compiled-in module: each transport in its own wire protocol, permissions read only from the proto option, the same request pipeline, the same registry and the same default-deny assertion. A method with no permission option is refused. Each registration names the proto package prefix it is confined to; a service outside that prefix, or inside one a compiled-in module holds, is refused with a typed error. Reserved for registration at run time: the package prefix `ext.` and, for REST paths written by annotation, `/api/v1/ext/`. Registration at build time is unchanged and closes when the node is built. Parent: `module-single-descriptor`

Seam: go-quicbaas `plugin-host` mounts and unmounts a sandboxed plugin's services through it, reached as `sdk/go/server`.

Acceptance: A service registered at run time from a descriptor set answers on all six transports and is denied without its permission; after removal it answers on none; a registration outside its prefix is refused.
