# Copyright (c) 2026 Jeremy Hahn
# Copyright (c) 2026 Automate The Things, LLC
#
# This file is part of go-qrdb.
#
# go-qrdb is dual-licensed:
#
# 1. GNU Affero General Public License v3.0 (AGPL-3.0)
#    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
#
# 2. Commercial License
#    Contact licensing@automatethethings.com for commercial licensing options.

# ============================================================================
# Per-feature integration test selection
# ============================================================================
#
# ONE table, mapping each docs/<feature>/ folder to the integration test
# files (relative to test/integration/) whose top-level Test functions
# belong to it. The Makefile's `integration-test-%` pattern rule reads this
# file: it extracts every `func Test...` from the mapped files and runs
# exactly those, via `go test -run`, over the self-spawned qrdbdharness
# suites in ./test/integration -- no Docker, no compose stack, each test file building its own qrdbd/qrdb binaries the way
# it always has (sdk/go/testutil/qrdbdharness).
#
# A feature below with an EMPTY value has not yet earned a non-Docker
# integration test: `make integration-test-<feature>` then runs zero tests
# and SAYS SO, rather than silently matching nothing. Three shapes of empty
# entry, each noted where it is declared:
#   - desktop-gui: covered by the Playwright suites of the qrdb-console
#     repository, which is not this Go harness.
#   - typescript-sdk: covered by `npm test` in sdk/typescript and by the
#     qrdb-console Playwright suites, not this Go harness.
#   - every other empty entry is a real coverage gap. test/integration/COVERAGE.md
#     is the per-transport accounting; it lists each by name.
#
# api-server is NOT empty: cli_multiprotocol_test.go is the self-spawned
# equivalent of the Docker suite's test/integration/api/cli_multiprotocol_test.go
# for the surface a CLI-selectable transport can reach (version, --server
# flag-format parsing, admin health/status/peers and their --output
# json/yaml forms), covering REST, gRPC, QUIC, MCP and Unix via
# startMultiProtocolNode plus the embedded transport directly (the CLI has
# no --transport/--server form that selects it at all). The Docker suite
# (test/integration/api/{grpc,rest,mcp,unix,cli_multiprotocol}_test.go, run
# by `make integration-test-standalone`) stays for CI; the kv command tree
# and cluster topology/membership remain covered by the key_value and
# clustering entries below, not duplicated here. metrics_test.go scrapes a raft
# node's Prometheus /metrics (the default gatherer, the WAL fsync histogram,
# the authentication requirement); metrics_tenant_names_test.go checks that no
# name a tenant gives its data is on it. grpc_web_test.go calls QRDBService over
# native gRPC and over gRPC-Web on the REST listener side by side and holds
# every caller to the same status code from both. rest_cors_test.go starts
# a node with a cors: block and checks the REST preflight headers.
#
# test/buildgates/feature_integration_coverage_test.go (run by
# `make check-integration-feature-coverage` in the Lint job) is the other
# reader of this file: it fails when a docs/*/architecture.md folder has no
# INTTEST_ entry here, or when a Test function anywhere in the NON-DOCKER
# package (test/integration -- test/integration/api is the compose-based
# suite and is out of scope for this mapping) is not
# named by any entry's files.
#
# A value is a space-separated list of paths relative to test/integration/,
# e.g. "kv_cli_test.go". Eight files declare no top-level Test
# function and belong to no feature on that account alone -- they are shared
# helpers, not suites, and nothing in them needs selecting:
# cluster_fault_test.go, helpers_test.go, membership_helpers_test.go,
# multi_protocol_helpers_test.go, objstore_s3stub_test.go,
# replica_forwarding_helpers_test.go, replica_forwarding_proxy_test.go,
# rolling_upgrade_helpers_test.go. main_test.go holds only TestMain, which
# runs whatever is selected. The clustering and replica_forwarding entries
# also name helper files that serve that one feature and hold no Test function.
#
# full-text-search has no CLI/SDK/transport surface at all (docs/full-text-search
# /cli.md), so it has no CLI integration test to select (#813, the m651
# standard: integration tests are CLI-driven E2E only). Its per-backend
# FTSIndex assertions (memory, file, Pebble) are unit tests in
# pkg/fts/fts_test.go, run under qrdb_fts by `make test-fts`.
#
# The variable name is INTTEST_ plus the feature folder's name with every
# `-` turned into `_` (make variable names may contain hyphens, but the
# pattern rule avoids the question entirely by computing the same
# substitution on both sides: $(INTTEST_$(subst -,_,$*))).

INTTEST_api_server          := cli_multiprotocol_test.go metrics_test.go metrics_tenant_names_test.go grpc_web_test.go rest_cors_test.go dpop_uri_test.go
# async-replica: a Go library with no CLI verb or configuration key (docs/async-replica/README.md). Its one
# cluster test, replica_etcd_source_test.go, needs the etcd listener and runs under etcd-compatibility.
INTTEST_async_replica       :=
INTTEST_attested_caller     :=
INTTEST_audit               := audit_cli_test.go audit_tenant_confinement_cli_test.go audit_replicated_cluster_test.go audit_home_cluster_test.go
INTTEST_auth_factors        := auth_cli_test.go auth_factor_condition_cli_test.go login_no_bearer_cli_test.go
INTTEST_backup_restore      := backup_cli_test.go backup_restore_test.go backup_destination_cli_test.go backup_raft_database_test.go
INTTEST_barrier_seal        := barrier_cli_test.go barrier_change_passphrase_cli_test.go barrier_permutations_cli_test.go cluster_seal_cli_test.go cluster_seal_test.go cluster_enable_encryption_test.go cluster_rolling_encryption_test.go enable_encryption_cli_test.go enable_encryption_test.go tenant_barrier_sealed_window_cli_test.go tenant_barrier_restart_cli_test.go fips_kdf_test.go seal_drain_cli_test.go seal_store_sdk_test.go
INTTEST_ceremony            := officer_ceremony_cli_test.go ceremony_forwarding_test.go ceremony_follower_forward_test.go
INTTEST_certificate_authority := ca_cli_test.go ca_delegate_cli_test.go clusterca_test.go cluster_ca_anchor_spof_test.go
INTTEST_capabilities        := cli_multiprotocol_test.go
INTTEST_clustering          := admin_test.go admin_cluster_cli_test.go admin_state_hash_cli_test.go cluster_test.go drain_test.go rebalance_cli_test.go join_request_cli_test.go join_token_cli_test.go join_p256_cli_test.go leader_transfer_cli_test.go member_record_test.go dynamic_membership_pebble_test.go cluster_founder_grow_cli_test.go rolling_upgrade_cli_test.go rolling_upgrade_mixed_cli_test.go rolling_upgrade_version_cli_test.go rolling_upgrade_sql_wire_test.go feature_withdraw_cli_test.go feature_data_manifest_test.go
# cluster-verification: the in-CI leader SIGKILL-under-load, leader
# partition and lease-read-after-leader-change tests. The soak itself
# (`make cluster-proof`) is not this harness and is never selected here.
INTTEST_cluster_verification := cluster_crash_test.go cluster_lease_test.go cluster_lease_bound_test.go cluster_partition_test.go cluster_ports_test.go upgrade_refuse_test.go upgrade_released_cli_test.go
INTTEST_collections         := collection_cli_test.go
INTTEST_configuration       :=
# coordination: SDK-only by design (docs/coordination/cli.md); the per-transport
# conformance coverage also lives in sdk/go/conformance/coordination_parity_test.go.
INTTEST_coordination        := coordination_sdk_test.go
INTTEST_credentials         := credential_cli_test.go
INTTEST_databases           := database_barrier_cli_test.go database_barrier_holders_cli_test.go database_catalog_cli_test.go database_defaults_sql_cli_test.go database_lifecycle_cli_test.go database_owner_forwarding_test.go multidb_scope_test.go dao_cluster_test.go vlog_barrier_tenant_cli_test.go vlog_cli_test.go vlog_tenant_confinement_cli_test.go
INTTEST_deployment          :=
INTTEST_desktop_gui         :=
INTTEST_distributed_locks   := lock_cli_test.go
INTTEST_embeddings          := embedding_cli_test.go
INTTEST_etcd_compatibility  := etcd_test.go etcd_txn_test.go etcd_compaction_cycle_test.go replica_etcd_source_test.go
INTTEST_etcd_range_delete   := etcd_range_delete_test.go
INTTEST_firstboot           := init_cli_test.go init_retry_test.go
# firstboot-seed: Go API only, no CLI verb, configuration key or network surface (docs/firstboot-seed/
# api.md); sdk/go/node/firstboot_seed_test.go drives Node.ApplyFirstBootSeed on standalone and raft nodes.
INTTEST_firstboot_seed      :=
# full-text-search: no CLI surface; its assertions are pkg/fts unit tests (see the note above).
INTTEST_full_text_search    :=
INTTEST_guarded_swap        := feature_gate_cluster_test.go write_guard_cluster_test.go
INTTEST_identity_rbac       := roles_cli_test.go roles_reconcile_all_cli_test.go roles_own_permissions_cli_test.go permission_catalog_cli_test.go role_grant_rule_cli_test.go tenant_agent_role_cli_test.go users_cli_test.go users_pending_cli_test.go invitation_cli_test.go registration_cli_test.go tenant_enrollment_cli_test.go tenant_owner_test.go tenant_owner_cli_test.go identity_hydrator_test.go cert_tenant_agreement_cli_test.go abac_policy_cli_test.go separation_posture_cli_test.go public_health_cli_test.go ca_delegate_policy_cli_test.go unix_peercred_cli_test.go
INTTEST_key_value           := kv_cli_test.go kv_test.go kv_version_cli_test.go kv_read_permission_test.go kv_restore_cli_test.go kv_restore_default_sm_cli_test.go batch_cli_test.go batch_import_cli_test.go batch_import_session_test.go dao_client_store_cli_test.go
INTTEST_key_wrapping        := key_wrapping_cli_test.go
INTTEST_leases              := lease_binding_test.go lease_cli_test.go lease_keepalive_test.go
# tenant_admin_read_after_create_test.go: TestTenantAdmin_ReadableTheMomentTheCreateAnswers (go-qrdb#1851).
INTTEST_multi_tenancy       := tenant_cli_test.go tenant_data_root_cli_test.go tenant_deleted_cli_test.go tenant_delete_identity_cli_test.go tenant_delete_credentials_cli_test.go tenant_isolation_cli_test.go tenant_status_cli_test.go isolation_raft_cluster_test.go isolation_raft_dedicated_wal_test.go isolation_raft_lease_test.go isolation_raft_rebalance_test.go isolation_raft_scale_test.go isolation_raft_shard_ids_test.go tenant_barrier_init_proof_cli_test.go tenant_barrier_signed_init_cli_test.go strict_home_cluster_test.go tenant_home_test.go tenant_home_dataplane_cli_test.go tenant_undo_reuse_cli_test.go tenant_so_cli_test.go tenant_first_admin_test.go fips_floor_order_test.go tenant_admin_read_after_create_test.go trusted_domain_entries_cluster_test.go
INTTEST_rag                 := rag_cli_test.go
INTTEST_rate_limit          := client_rate_limit_cli_test.go client_rate_limit_embedded_test.go
INTTEST_release             :=
INTTEST_replica_forwarding  := replica_forwarding_grpc_test.go replica_forwarding_mcp_test.go replica_forwarding_mixed_test.go replica_forwarding_quic_test.go replica_forwarding_rest_test.go replica_forwarding_test.go
INTTEST_row_locking         := sql_row_lock_test.go
INTTEST_run_modes           := run_modes_standalone_cli_test.go run_modes_guard_cli_test.go qrdbd_cli_test.go completion_cli_test.go
INTTEST_secondary_indexes   := index_cli_test.go dao_cluster_test.go index_restart_test.go
INTTEST_shamir_custody      := barrier_cli_test.go tenant_barrier_officer_cli_test.go tenant_barrier_shamir_cluster_cli_test.go operator_tls_holder_cli_test.go
INTTEST_sql                 := sql_alter_rewrite_test.go sql_autoincrement_test.go sql_catalog_enumeration_test.go sql_date_range_test.go sql_ddl_test.go sql_engine_tables_cli_test.go sql_pgsql_literals_test.go sql_query_cli_test.go sql_query_tenant_scope_test.go sql_readonly_ddl_test.go sql_test.go entity_bridge_test.go
INTTEST_sqlite_vfs          := sqlite_vfs_cli_test.go cli_step_timeout_test.go
INTTEST_storage_engines     := admin_node_compaction_cli_test.go database_objstore_test.go objstore_credentials_cli_test.go objstore_drop_reclaim_test.go objstore_provider_cli_test.go objstore_s3stub_signature_test.go objstore_volume_isolation_cli_test.go sm_storage_file_test.go storage_tuning_cli_test.go
INTTEST_tenant_dek          := dek_test.go dek_cli_test.go
INTTEST_time_series         := ts_cli_test.go
INTTEST_transactions        := sql_transaction_test.go tx_cli_test.go
INTTEST_trust_anchors       := tenant_trust_anchors_cli_test.go
INTTEST_trust_bootstrap     := bootstrap_cli_test.go
INTTEST_typescript_sdk      :=
INTTEST_vectors             := vector_cli_test.go vector_namespace_update_cli_test.go
INTTEST_volume_pools        := volume_pool_cli_test.go volume_boot_cli_test.go volume_boot_degraded_cli_test.go volume_move_cli_test.go volume_move_shutdown_cli_test.go
INTTEST_watch               := watch_cli_test.go watch_progress_sdk_test.go
