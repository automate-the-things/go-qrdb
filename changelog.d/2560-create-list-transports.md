Added:

- feat(dek): create and list named tenant DEKs on every transport.
  `DEKServicer.CreateKey` and `ListKeys` are tenant-scoped like the other
  DEK verbs. They return `*dek.UnsupportedError` (501 / `UNIMPLEMENTED`)
  when the node's DEK provider has no named keys. New RPCs
  `TenantDEKCreateKey` (permission `dek:create`, Admin) and
  `TenantDEKListKeys` (permission `dek:list`, Admin and Operator), REST
  `POST /v1/dek/keys/create` and `GET /v1/dek/keys`, QUIC `dek.CreateKey` and
  `dek.ListKeys`, MCP `qrdb_dek_create_key` and `qrdb_dek_list_keys`, and the
  embedded transport's `TenantDEKCreateKey` and `TenantDEKListKeys`. The
  responses carry names and metadata, never key material. Named-key errors
  map to `NOT_FOUND`, `ALREADY_EXISTS` and `FAILED_PRECONDITION` (#2560).
