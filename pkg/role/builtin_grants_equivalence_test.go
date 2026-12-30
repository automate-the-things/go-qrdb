// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package role

import (
	"os"
	"os/exec"
	"sort"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// ---------------------------------------------------------------------------
// Golden-set drift guard
//
// This file used to compare the registry-derived permission.RolePermissions
// projection against five hand-maintained functions (soPermissions,
// adminPermissions, operatorPermissions, userPermissions,
// auditorPermissions) that lived in store.go. That equivalence proof passed
// exactly (verified before the hand-maintained functions were deleted) and
// the hand-maintained functions are now gone — role placement is registered
// once, as metadata on the permission, in
// pkg/permission/builtin_role_grants.go.
//
// The five golden slices below are the frozen literal snapshot of that
// proven-equivalent state. They exist ONLY to catch future silent drift in
// pkg/permission/builtin_role_grants.go (an accidental permission add/remove
// on a built-in role): a change here is a privilege-escalation or
// availability review item, not a routine update. Deliberately-added grants
// must update BOTH this file and builtin_role_grants.go in the same change.
// ---------------------------------------------------------------------------

var goldenSOPermissions = []permission.Permission{
	permission.SealBootstrap, permission.SealUnseal, permission.SealSeal,
	permission.SealStatus, permission.SealRotateRootKey, permission.SealRekey,
	permission.SealGenerateRecovery,
	permission.SealInitializeShamir,
	permission.SealOfficerRegister, permission.SealOfficerList, permission.SealOfficerRevoke,
	permission.CeremonyInitialize, permission.CeremonySignCSR, permission.CeremonyStatus,
	permission.CertsIssue, permission.CertsEnroll, permission.CertsDelegate, permission.CertsRevoke,
	permission.CertsList, permission.CertsRead,
	permission.TrustAnchorsAdd, permission.TrustAnchorsList, permission.TrustAnchorsRemove,
	permission.RolesCreate, permission.RolesRead, permission.RolesUpdate,
	permission.RolesDelete, permission.RolesList, permission.RolesAssign,
	permission.RolesUnassign, permission.PermissionsList,
	permission.GroupsCreate, permission.GroupsRead, permission.GroupsUpdate,
	permission.GroupsDelete, permission.GroupsList, permission.GroupsAddMember,
	permission.GroupsRemoveMember,
	permission.UsersCreate, permission.UsersRead, permission.UsersUpdate, permission.UsersRecordLogin,
	permission.UsersDelete, permission.UsersList, permission.UsersEnable,
	permission.UsersDisable, permission.UsersSuspend, permission.UsersUnsuspend,
	permission.UsersInvite,
	permission.ServicePrincipalsCreate, permission.ServicePrincipalsRead, permission.ServicePrincipalsList, permission.ServicePrincipalsDisable, permission.ServicePrincipalsDelete, permission.ServicePrincipalsBindCredential, permission.ServicePrincipalsUnbindCredential,
	permission.TenantsCreate, permission.TenantsRead, permission.TenantsUpdate,
	permission.TenantsDelete, permission.TenantsList, permission.TenantsSetRegistration, permission.TenantsSetEnrollment,
	permission.TenantsSetIsolation, permission.TenantsSetEntitlements, permission.TenantsSetStatus,
	permission.KeysCreate, permission.KeysDelete, permission.KeysList, permission.KeysGet,
	permission.KeysImport, permission.KeysExport,
	permission.EscrowCreate, permission.EscrowRecover, permission.EscrowList, permission.EscrowRevoke,
	permission.BackendsList, permission.BackendsRead,
	permission.PINRead, permission.PINWrite,
	permission.PIVRead, permission.PIVWrite, permission.PIVDelete,
	permission.PasswordsOverrideOwnership,
	permission.AuditRead, permission.AuditQuery, permission.AuditDelete, permission.AuditVerify, permission.AuditVerifyReplicated,
	permission.AdminHealth, permission.AdminStatus, permission.AdminPeers,
	permission.AdminAddMember, permission.AdminRemoveMember,
	permission.AdminSnapshot, permission.AdminDrain, permission.AdminCapabilities,
	permission.AuthFactorEnroll, permission.AuthFactorList, permission.AuthFactorRevoke,
	permission.CACreate, permission.CARead, permission.CAList, permission.CAUpdate,
	permission.ACMEAccountsRead, permission.ACMEAccountsList, permission.ACMEAccountsDisable,
	permission.ACMEOrdersRead, permission.ACMEOrdersList,
	permission.ACMEEABRead, permission.ACMEEABList,
	permission.ACMEEABCreate, permission.ACMEEABDelete,
	permission.SealStoreManage,
}

var goldenAdminPermissions = []permission.Permission{
	permission.KeysCreate, permission.KeysRotate, permission.KeysDelete,
	permission.KeysList, permission.KeysGet,
	permission.KeysWrap, permission.KeysUnwrap,
	permission.DEKRotate, permission.DEKRewrap, permission.DEKRetire, permission.DEKStatus,
	permission.DEKCreate, permission.DEKList, permission.DEKDisable, permission.DEKDestroy,
	permission.DEKRewrapKey,
	permission.KeysImport, permission.KeysExport,
	permission.EscrowCreate, permission.EscrowRecover, permission.EscrowList, permission.EscrowRevoke,
	permission.CertsIssue, permission.CertsEnroll, permission.CertsDelegate, permission.CertsRevoke,
	permission.CertsList, permission.CertsRead,
	permission.TrustAnchorsAdd, permission.TrustAnchorsList, permission.TrustAnchorsRemove,
	permission.BackendsList, permission.BackendsRead,
	permission.PINRead, permission.PINWrite,
	permission.PIVRead, permission.PIVWrite, permission.PIVDelete,
	permission.PasswordsRead, permission.PasswordsWrite, permission.PasswordsDelete,
	permission.PasswordsGenerate, permission.PasswordsLock, permission.PasswordsUnlock,
	permission.PasswordsOverrideOwnership,
	permission.SSHRead, permission.SSHWrite, permission.SSHDelete,
	permission.SealUnseal, permission.SealSeal, permission.SealStatus,
	permission.SealOfficerRegister, permission.SealOfficerList, permission.SealOfficerRevoke,
	permission.CeremonyStatus,
	permission.TenantsRead, permission.TenantsUpdate,
	permission.TenantsDelete, permission.TenantsList, permission.TenantsSetRegistration, permission.TenantsSetEnrollment,
	permission.TenantBarrierInit, permission.TenantBarrierUnseal,
	permission.TenantBarrierSeal, permission.TenantBarrierStatus,
	permission.TenantBarrierEnableEncryption,
	permission.TenantBarrierOfficerRegister, permission.TenantBarrierOfficerList,
	permission.TenantBarrierOfficerRevoke, permission.TenantBarrierRekey,
	permission.UsersCreate, permission.UsersRead, permission.UsersUpdate, permission.UsersRecordLogin,
	permission.UsersDelete, permission.UsersList, permission.UsersEnable,
	permission.UsersDisable, permission.UsersSuspend, permission.UsersUnsuspend,
	permission.UsersAddCertBinding, permission.UsersInvite,
	permission.ServicePrincipalsCreate, permission.ServicePrincipalsRead, permission.ServicePrincipalsList, permission.ServicePrincipalsDisable, permission.ServicePrincipalsDelete, permission.ServicePrincipalsBindCredential, permission.ServicePrincipalsUnbindCredential,
	permission.RolesCreate, permission.RolesRead, permission.RolesUpdate,
	permission.RolesList, permission.RolesAssign,
	permission.RolesUnassign, permission.PermissionsList,
	permission.GroupsCreate, permission.GroupsRead, permission.GroupsUpdate,
	permission.GroupsList, permission.GroupsAddMember, permission.GroupsRemoveMember,
	permission.VlogCreate, permission.VlogExpire,
	permission.VlogList, permission.VlogAppend, permission.VlogGet,
	permission.VlogProof, permission.VlogHead,
	permission.AdminHealth, permission.AdminStatus, permission.AdminPeers,
	permission.AdminAddMember, permission.AdminRemoveMember,
	permission.AdminSnapshot, permission.AdminDrain, permission.AdminCapabilities,
	// The node keyspace's compaction policy, ScopeCross: effective only for
	// system-tenant Admin.
	permission.AdminNodeCompaction,
	// Replica state hashes, ScopeCross: effective only for system-tenant
	// Admin.
	permission.AdminStateHash,
	// Withdrawing a cluster feature's uncommitted activation, ScopeCross:
	// effective only for system-tenant Admin.
	permission.AdminFeatureWithdraw,
	// Starting a shard, ScopeCross: effective only for system-tenant Admin.
	permission.AdminStartShard,
	// Minting a cluster join token, ScopeCross: effective only for
	// system-tenant Admin (owner ruling, 2026-10-06 -- see
	// pkg/permission/cluster_join_token_scope.go).
	permission.ClusterJoinToken,
	permission.MVCCRestore,
	// Database lifecycle, seal and unseal included, own tenant only
	// (go-qrdb#1278). Key custody -- rekey, initialize_shamir, officer_* --
	// stays out.
	permission.DatabasesCreate, permission.DatabasesRead, permission.DatabasesList,
	permission.DatabasesUpdate, permission.DatabasesDelete,
	permission.DatabasesCreateRaft, permission.DatabasesCreateVolume, permission.DatabasesScale,
	permission.DatabasesBarrierStatus, permission.DatabasesSeal, permission.DatabasesUnseal,
	// The credentials:* family, held in its own tenant (go-qrdb#1185).
	permission.CredentialsSubmit, permission.CredentialsStore, permission.CredentialsStrategy,
	permission.CredentialsRetrieve, permission.CredentialsDelete, permission.CredentialsList,
	permission.CredentialsRotate, permission.CredentialsRetrieveVersion,
	permission.CredentialsListVersions, permission.CredentialsGCExpired,
	permission.AuditRead, permission.AuditQuery, permission.AuditDelete,
	permission.TenantsListCross, permission.TenantsCreateCross, permission.TenantsApprove,
	permission.TenantsReadCross, permission.TenantsDeleteCross, permission.TenantsUpdateCross,
	permission.TenantsSetRegistrationCross, permission.TenantsSetEnrollmentCross,
	// Cross-scope reads of another tenant's roles and users, row #1768; effective only for system-tenant Admin.
	permission.RolesReadCross, permission.RolesListCross, permission.UsersReadCross, permission.UsersListCross,
	// Tenant provisioning, ScopeCross: effective only for system-tenant Admin.
	// tenants:set_quotas is new to Admin: the quotas routes now check it
	// rather than tenants:update, and the platform operator must hold it.
	permission.TenantsCreate, permission.TenantsSetQuotas,
	permission.TenantsSetEntitlements, permission.TenantsSetIsolation,
	permission.TenantsSetStatus,
	// Retired-tenant listing and reconcile, cross-scope: effective only for
	// system-tenant Admin.
	permission.TenantsListDeleted, permission.TenantsReconcileDeleted,
	permission.RolesReconcileAll,
	permission.VolumePoolCreate, permission.VolumePoolList, permission.VolumePoolRead,
	permission.VolumePoolUpdate, permission.VolumePoolDelete,
	// volume_pools:move (start/cancel a tenant move, row 925) is ScopeCross: effective only for system-tenant Admin.
	permission.VolumePoolMove,
	permission.RegistrationConfigRead, permission.RegistrationConfigUpdate,
	permission.CertsRevokeCross,
	permission.SecretsRead, permission.SecretsWrite, permission.SecretsDelete,
	permission.SecretsList,
	permission.TrustRead, permission.TrustWrite,
	permission.ACMERead, permission.ACMEWrite,
	permission.ObjStoreAll,
	permission.OrchestratorAll,
	permission.SchedulerAll,
	permission.MessagingAll,
	permission.ParametersAll,
	permission.DynamicSecretsAll,
	permission.ProjectAll,
	permission.OllamaAll,
	permission.CACreate, permission.CARead, permission.CAList, permission.CAUpdate,
	permission.ACMEAccountsRead, permission.ACMEAccountsList, permission.ACMEAccountsDisable,
	permission.ACMEOrdersRead, permission.ACMEOrdersList,
	permission.ACMEEABRead, permission.ACMEEABList,
	permission.ACMEEABCreate, permission.ACMEEABDelete,
	permission.DevicesOnboard, permission.OTAActivate, permission.OTAConfirm,
	permission.DevicePair, permission.DeviceRevoke, permission.DeviceShare, permission.DeviceSync,
	permission.ABACPoliciesCreate, permission.ABACPoliciesRead, permission.ABACPoliciesList,
	permission.ABACPoliciesUpdate, permission.ABACPoliciesDelete,
}

var goldenOperatorPermissions = []permission.Permission{
	permission.KeysSign, permission.KeysVerify,
	permission.KeysEncrypt, permission.KeysDecrypt,
	permission.KeysList, permission.KeysGet,
	permission.DEKEncrypt, permission.DEKDecrypt, permission.DEKRewrap, permission.DEKStatus, permission.DEKList,
	permission.KeysRotate,
	permission.KeysDerive,
	permission.BackendsList, permission.BackendsRead,
	permission.PINRead, permission.PIVRead, permission.PIVUse,
	permission.PasswordsRead, permission.PasswordsWrite, permission.PasswordsDelete,
	permission.PasswordsGenerate, permission.PasswordsLock, permission.PasswordsUnlock,
	permission.SSHRead, permission.SSHWrite, permission.SSHDelete,
	permission.SealUnseal, permission.SealSeal, permission.SealStatus,
	permission.CeremonyStatus,
	permission.KVPut, permission.KVGet, permission.KVDelete,
	permission.KVList, permission.KVExists, permission.KVRange,
	permission.MVCCPutWithLease, permission.MVCCGetRevision,
	permission.MVCCGetAtRevision, permission.MVCCRange,
	permission.MVCCCompact, permission.MVCCCurrentRevision,
	permission.MVCCRestore, permission.MVCCMovePrefix,
	permission.TransactionExecute,
	permission.BatchExecute,
	permission.WatchWatch, permission.WatchWatchPrefix,
	permission.LeaseGrant, permission.LeaseRevoke,
	permission.LeaseKeepAlive, permission.LeaseTTL, permission.LeaseList,
	permission.LocksAcquire, permission.LocksRelease, permission.LocksExtend,
	permission.LocksStatus, permission.LocksList,
	permission.IndexCreate, permission.IndexDrop,
	permission.IndexQuery, permission.IndexScan,
	permission.TSWrite, permission.TSWriteBatch,
	permission.TSQuery, permission.TSAggregate,
	permission.TSWritePoint, permission.TSRichQuery, permission.TSGetRetention, permission.TSListMetrics,
	permission.VectorNamespaceCreate, permission.VectorNamespaceUpdate, permission.VectorNamespaceDelete,
	permission.VectorNamespaceList, permission.VectorNamespaceInfo,
	permission.VectorUpsert, permission.VectorGet, permission.VectorDelete,
	permission.VectorBatchUpsert, permission.VectorBatchDelete, permission.VectorList,
	permission.VectorUpdateMetadata, permission.VectorSearchSimilar,
	permission.VectorSearchByMetadata, permission.VectorHybridSearch,
	permission.VectorSearchByID, permission.VectorRebuildIndex,
	permission.VectorGetRebuildProg, permission.VectorGetIndexStats,
	permission.VectorCompact, permission.VectorGetCompactProg,
	permission.VlogSignHead,
	permission.VlogList, permission.VlogAppend, permission.VlogGet,
	permission.VlogProof, permission.VlogHead,
	permission.AdminHealth, permission.AdminStatus,
	permission.AuditRead,
	permission.ObjStorePut, permission.ObjStoreGet, permission.ObjStoreDelete,
	permission.ObjStoreList, permission.ObjStoreHead, permission.ObjStoreCopy,
	permission.ObjStoreArchive, permission.ObjStoreRestore,
	permission.ObjStoreVerify, permission.ObjStoreBatch,
	permission.ObjStoreReadPolicy, permission.ObjStoreReadBackend,
	permission.ObjStoreReadStats, permission.ObjStoreTenantUsage,
	permission.ObjStoreTenantQuotaRead,
	permission.OrchestratorSpawn, permission.OrchestratorPrompt,
	permission.OrchestratorStatus, permission.OrchestratorClose,
	permission.OrchestratorList, permission.OrchestratorTaskCreate,
	permission.OrchestratorTaskRead, permission.OrchestratorTaskList,
	permission.OrchestratorTaskClaim, permission.OrchestratorTaskReadmit,
	permission.OrchestratorTaskBlock, permission.OrchestratorTaskComplete,
	permission.OrchestratorTaskDecompose, permission.OrchestratorArtifactSubmit,
	permission.OrchestratorArtifactRead, permission.OrchestratorJobStart,
	permission.OrchestratorJobRead, permission.OrchestratorJobList,
	permission.OrchestratorJobCancel, permission.OrchestratorBackendList,
	permission.OrchestratorDiscover, permission.OrchestratorHook,
	permission.OrchestratorWorkflowRead, permission.OrchestratorWorkflowWrite,
	permission.OrchestratorHealth, permission.OrchestratorInference,
	permission.OrchestratorAgentRegister, permission.OrchestratorAgentRead,
	permission.OrchestratorAgentList, permission.OrchestratorAgentRemove,
	permission.OrchestratorAgentHeartbeat, permission.OrchestratorCacheRead,
	permission.OrchestratorCacheWrite, permission.OrchestratorBroadcast,
	permission.MessagingChannelCreate, permission.MessagingChannelRead,
	permission.MessagingChannelList, permission.MessagingChannelDelete,
	permission.MessagingPublish, permission.MessagingSubscribe,
	permission.MessagingUnsubscribe, permission.MessagingWatch,
	permission.MessagingStats,
	permission.SchedulerCreate, permission.SchedulerRead, permission.SchedulerList,
	permission.SchedulerUpdate, permission.SchedulerDelete,
	permission.SchedulerTrigger, permission.SchedulerPause,
	permission.SchedulerResume, permission.SchedulerCancel,
	permission.SchedulerHistory, permission.SchedulerStatus,
	permission.ParametersRead, permission.ParametersWrite,
	permission.ParametersDelete, permission.ParametersList,
	permission.ParametersSearch,
	permission.DynamicSecretsGenerate, permission.DynamicSecretsLeaseRenew,
	permission.DynamicSecretsLeaseRevoke, permission.DynamicSecretsLeaseList,
	permission.ProjectCreate, permission.ProjectRead, permission.ProjectList,
	permission.ProjectUpdate, permission.ProjectDelete,
	permission.OllamaHealth, permission.OllamaModelList,
	permission.OllamaModelInfo, permission.OllamaEmbed,
	permission.CARead, permission.CAList,
	permission.ACMEAccountsRead, permission.ACMEAccountsList,
	permission.ACMEOrdersRead, permission.ACMEOrdersList,
	permission.ACMEEABRead, permission.ACMEEABList,
}

var goldenUserPermissions = []permission.Permission{
	permission.KeysSign, permission.KeysVerify,
	permission.KeysEncrypt, permission.KeysDecrypt,
	permission.DEKEncrypt, permission.DEKDecrypt,
	permission.KeysDerive,
	permission.KeysGet, permission.KeysList,
	permission.PIVUse,
	permission.PasswordsRead, permission.PasswordsWrite, permission.PasswordsDelete,
	permission.PasswordsLock, permission.PasswordsUnlock,
	permission.AdminHealth, permission.AdminStatus,
	permission.VlogList, permission.VlogAppend, permission.VlogGet,
	permission.VlogProof, permission.VlogHead,
	permission.OrchestratorSpawn, permission.OrchestratorPrompt,
	permission.OrchestratorStatus, permission.OrchestratorClose,
	permission.OrchestratorList, permission.OrchestratorTaskCreate,
	permission.OrchestratorTaskRead, permission.OrchestratorTaskList,
	permission.OrchestratorTaskDecompose, permission.OrchestratorArtifactRead,
	permission.OrchestratorJobStart, permission.OrchestratorJobRead,
	permission.OrchestratorJobList, permission.OrchestratorJobCancel,
	permission.OrchestratorWorkflowRead, permission.OrchestratorHealth,
	permission.OrchestratorInference,
}

var goldenAuditorPermissions = []permission.Permission{
	permission.AuditRead, permission.AuditQuery, permission.AuditStream, permission.AuditVerify, permission.AuditVerifyReplicated,
	permission.AdminHealth, permission.AdminStatus, permission.AdminPeers,
	permission.UsersList, permission.UsersRead,
	permission.RolesList, permission.RolesRead, permission.PermissionsList,
	permission.GroupsList, permission.GroupsRead,
	permission.CertsList, permission.CertsRead,
	permission.BackendsList, permission.BackendsRead,
	permission.PINRead, permission.PIVRead, permission.PasswordsRead,
	permission.TenantsList, permission.TenantsRead,
	permission.KeysList, permission.KeysGet,
	permission.EscrowList,
	permission.CeremonyStatus,
	permission.AuthFactorList,
	permission.VlogList, permission.VlogGet, permission.VlogProof, permission.VlogHead,
	permission.OrchestratorStatus, permission.OrchestratorList,
	permission.OrchestratorTaskRead, permission.OrchestratorTaskList,
	permission.OrchestratorJobRead, permission.OrchestratorJobList,
	permission.OrchestratorWorkflowRead, permission.OrchestratorAgentRead,
	permission.OrchestratorAgentList, permission.OrchestratorBackendList,
	permission.OrchestratorHealth,
	permission.CARead, permission.CAList,
	permission.ACMEAccountsRead, permission.ACMEAccountsList,
	permission.ACMEOrdersRead, permission.ACMEOrdersList,
	permission.ACMEEABRead, permission.ACMEEABList,
}

// permSet converts a permission slice to a set for order-independent
// comparison.
func permSet(perms []permission.Permission) map[permission.Permission]struct{} {
	set := make(map[permission.Permission]struct{}, len(perms))
	for _, p := range perms {
		set[p] = struct{}{}
	}
	return set
}

// assertSameSet fails the test with a precise diff when got and want are not
// the exact same set of permissions.
func assertSameSet(t *testing.T, roleName string, got, want []permission.Permission) {
	t.Helper()
	gotSet := permSet(got)
	wantSet := permSet(want)

	var missing, extra []permission.Permission
	for p := range wantSet {
		if _, ok := gotSet[p]; !ok {
			missing = append(missing, p)
		}
	}
	for p := range gotSet {
		if _, ok := wantSet[p]; !ok {
			extra = append(extra, p)
		}
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	sort.Slice(extra, func(i, j int) bool { return extra[i] < extra[j] })

	if len(missing) > 0 || len(extra) > 0 {
		t.Errorf("%s: registry-derived permission set does not match the golden set\n  missing (in golden, not derived): %v\n  extra (in derived, not golden):   %v",
			roleName, missing, extra)
	}
}

// TestBuiltinRoleGrants_SOMatchesGoldenSet pins the Security Officer role's
// registry-derived permission set against the frozen golden snapshot. See
// the package doc above: this is the drift guard left behind after the
// hand-maintained soPermissions() function it once cross-checked was
// deleted.
func TestBuiltinRoleGrants_SOMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "so", permission.RolePermissions(permission.RoleSO), goldenSOPermissions)
}

// TestBuiltinRoleGrants_AdminMatchesGoldenSet is the Admin counterpart of
// TestBuiltinRoleGrants_SOMatchesGoldenSet.
func TestBuiltinRoleGrants_AdminMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "admin", permission.RolePermissions(permission.RoleAdmin), goldenAdminPermissions)
}

// TestBuiltinRoleGrants_OperatorMatchesGoldenSet is the Operator counterpart
// of TestBuiltinRoleGrants_SOMatchesGoldenSet.
func TestBuiltinRoleGrants_OperatorMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "operator", permission.RolePermissions(permission.RoleOperator), goldenOperatorPermissions)
}

// TestBuiltinRoleGrants_UserMatchesGoldenSet is the User counterpart of
// TestBuiltinRoleGrants_SOMatchesGoldenSet.
func TestBuiltinRoleGrants_UserMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "user", permission.RolePermissions(permission.RoleUser), goldenUserPermissions)
}

// TestBuiltinRoleGrants_AuditorMatchesGoldenSet is the Auditor counterpart of
// TestBuiltinRoleGrants_SOMatchesGoldenSet.
func TestBuiltinRoleGrants_AuditorMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "auditor", permission.RolePermissions(permission.RoleAuditor), goldenAuditorPermissions)
}

// goldenTenantAgentPermissions is the tenant-agent grant set of row #1877
// slice 1: read the tenant's users, roles, permissions and audit; read and
// write its data; slice 3 (ruling 1876, item 436) adds roles:assign and
// roles:unassign, bounded to custom roles. No role create, update or delete.
var goldenTenantAgentPermissions = []permission.Permission{
	permission.UsersRead, permission.UsersList,
	permission.RolesRead, permission.RolesList, permission.PermissionsList,
	permission.GroupsRead, permission.GroupsList,
	permission.RolesAssign, permission.RolesUnassign,
	permission.AuditRead, permission.AuditQuery, permission.AuditStream,
	permission.KVPut, permission.KVGet, permission.KVDelete,
	permission.KVList, permission.KVExists, permission.KVRange,
	permission.MVCCGetRevision, permission.MVCCGetAtRevision,
	permission.MVCCRange, permission.MVCCCurrentRevision,
	permission.TransactionExecute, permission.BatchExecute,
	permission.DatabasesRead, permission.DatabasesList,
	permission.WatchWatch, permission.WatchWatchPrefix,
	permission.LeaseGrant, permission.LeaseRevoke, permission.LeaseKeepAlive,
	permission.LeaseTTL, permission.LeaseList, permission.MVCCPutWithLease,
	permission.IndexQuery, permission.IndexScan,
	permission.TSWrite, permission.TSWriteBatch, permission.TSQuery, permission.TSAggregate,
	permission.TSWritePoint, permission.TSRichQuery, permission.TSGetRetention, permission.TSListMetrics,
	permission.VectorUpsert, permission.VectorGet, permission.VectorDelete,
	permission.VectorBatchUpsert, permission.VectorBatchDelete, permission.VectorList,
	permission.VectorUpdateMetadata, permission.VectorSearchSimilar,
	permission.VectorSearchByMetadata, permission.VectorHybridSearch,
	permission.VectorSearchByID,
	permission.VectorNamespaceList, permission.VectorNamespaceInfo,
	permission.VectorGetIndexStats, permission.VectorGetRebuildProg,
	permission.VectorGetCompactProg,
}

func TestBuiltinRoleGrants_TenantAgentMatchesGoldenSet(t *testing.T) {
	assertSameSet(t, "tenant-agent", permission.RolePermissions(permission.RoleTenantAgent), goldenTenantAgentPermissions)
	for _, r := range BuiltInRoles("acme") {
		if r.Name == RoleNameTenantAgent {
			assertSameSet(t, "tenant-agent record", r.Permissions, goldenTenantAgentPermissions)
			return
		}
	}
	t.Fatal("BuiltInRoles(acme) has no tenant-agent record")
}

// TestBuiltInRoles_LateRegistrationLandsInDeclaredRole is the ordering-hazard
// proof required alongside the registry inversion: BuiltInRoles must
// materialize permission.RolePermissions lazily, at role-seed time, not
// cache a value computed at package-init time. This test runs long after
// every package init() in the program has completed (Go test binaries run
// all init()s before any test function), so registering a brand-new
// permission and role grant here — exactly what a higher layer such as
// go-quicbaas or go-xkms does at server-bootstrap time, before role seeding
// — simulates a late contribution. It must appear in BuiltInRoles' Admin
// role the very next time BuiltInRoles is called.
//
// permission.Register / permission.RegisterRoleGrant are additive-only by
// design (mirroring permission.RegisterScope — there is no unregister), so
// the probe runs in a re-executed copy of this test binary: the child's
// process-global registry takes the "test:" permission and dies with the
// child, and this process's registry is left exactly as it was found. Run in
// process, the probe outlived the test and failed the golden-set exact match
// and this test's own precondition on every -count iteration after the first.
func TestBuiltInRoles_LateRegistrationLandsInDeclaredRole(t *testing.T) {
	if os.Getenv(lateRegistrationChildEnv) == "1" {
		lateRegistrationProbe(t)
		return
	}

	args := []string{"-test.run=^TestBuiltInRoles_LateRegistrationLandsInDeclaredRole$", "-test.count=1"}
	if dir := os.Getenv("GOCOVERDIR"); dir != "" {
		args = append(args, "-test.gocoverdir="+dir)
	}
	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and the arguments are compile-time literals plus the GOCOVERDIR the go tool exported for this run. No shell is involved.
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), lateRegistrationChildEnv+"=1")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("late-registration probe failed in the child process: %v\n%s", err, out)
	}
}

// lateRegistrationChildEnv marks the re-executed child that runs
// lateRegistrationProbe against its own, disposable, permission registry.
const lateRegistrationChildEnv = "QRDB_ROLE_LATE_REGISTRATION_CHILD"

// lateRegistrationProbe registers a brand-new permission and Admin grant and
// asserts BuiltInRoles reports it. It mutates the process-global permission
// registry irreversibly, so it runs only in the child process.
func lateRegistrationProbe(t *testing.T) {
	t.Helper()
	const late permission.Permission = "test:late-registration-builtinroles"

	before := roleByName(BuiltInRoles("late-reg-tenant"), RoleNameAdmin)
	for _, p := range before.Permissions {
		if p == late {
			t.Fatalf("precondition failed: %q already present on Admin", late)
		}
	}

	permission.Register(late)
	permission.RegisterRoleGrant(permission.RoleAdmin, late)

	after := roleByName(BuiltInRoles("late-reg-tenant"), RoleNameAdmin)
	found := false
	for _, p := range after.Permissions {
		if p == late {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("Admin role after late registration = %v, missing %q", after.Permissions, late)
	}
}
