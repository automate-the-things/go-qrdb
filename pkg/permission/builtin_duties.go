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

package permission

// ---------------------------------------------------------------------------
// Built-in duty declarations
//
// This file states, for every qrdb permission whose separated duty matters,
// which side of the FIPS 140-3 AS10.03 governance / cryptographic-use line it
// falls on. Two groups need a declaration:
//
//   - DutyGovernance — every permission the Security Officer holds by default.
//     RegisterRoleGrant will not place an undeclared permission on the
//     Security Officer role, so this group and registerSOGrants in
//     builtin_role_grants.go cannot silently drift apart: adding an SO grant
//     without declaring the permission's duty panics at init().
//   - DutyCryptoUse — every permission that performs a cryptographic
//     primitive with key material. Declaring these is what permanently bars
//     them from the Security Officer role, and (because declarations are
//     immutable) what stops a later re-declaration from relabelling them as
//     governance.
//
// Every other permission — the whole tenant data plane, and the read/write
// surfaces of families the Security Officer has no part in — is deliberately
// left undeclared. Undeclared means "not Security-Officer business", which is
// both the truth and the fail-safe answer.
//
// registerBuiltInDuties is called from builtin_role_grants.go's init(), before
// the grants themselves, rather than from an init() here: the ordering is a
// hard requirement (a grant is validated against the declaration), so it is
// expressed as an explicit call rather than left to depend on file ordering.
// ---------------------------------------------------------------------------

// registerBuiltInDuties declares the duty of every qrdb permission the
// Security-Officer separation-of-duties guard needs to reason about.
func registerBuiltInDuties() {
	registerCryptoUseDuties()
	registerGovernanceDuties()
}

// registerCryptoUseDuties declares the permissions that perform a
// cryptographic primitive with key material the module holds. FIPS 140-3
// AS10.03 bars the Security Officer from all of them.
//
// keys:sign, keys:encrypt, keys:decrypt, keys:wrap, keys:unwrap and
// keys:derive are also caught by the resource-independent verb backstop in
// duty.go; they are declared anyway so the classification is stated where a
// reader looks for it rather than inferred from a spelling. keys:verify and
// piv:use have no such backstop — "verify" is ambiguous across families and
// "use" says nothing on its own — so for those two the declaration is the
// only thing standing between them and a Security Officer grant.
func registerCryptoUseDuties() {
	RegisterDuty(DutyCryptoUse,
		// Asymmetric and symmetric primitives over caller-supplied input.
		KeysSign, KeysVerify, KeysEncrypt, KeysDecrypt,
		// Signing a verifiable log's head is a use of the owner's key, so
		// it sits beside keys:sign and stays off the Security Officer.
		VlogSignHead,
		// Key transport and key agreement / derivation. Wrapping and
		// unwrapping move key material under another key, and derivation
		// (KDF / ECDH) produces new key material from existing key material;
		// both are key USE, distinct from the keys:import / keys:export
		// lifecycle verbs the Security Officer does hold.
		KeysWrap, KeysUnwrap, KeysDerive,
		// Hardware-token key use. piv:use is "use a PIV slot key for
		// cryptographic operations" — the same duty as keys:sign, reached
		// through a smart card. The Security Officer administers PIV slots
		// (piv:read / piv:write / piv:delete) but never uses their keys.
		PIVUse,
		// Tenant DEK keyring use. Encrypt, decrypt and rewrap apply a tenant
		// key to caller data; rotate, retire, create, disable, destroy,
		// status and list are lifecycle and read verbs and stay undeclared
		// like the rest of the data plane.
		DEKEncrypt, DEKDecrypt, DEKRewrap,
	)
}

// registerGovernanceDuties declares the module-governance permissions the
// Security Officer holds. Grouped by family, in the order registerSOGrants
// places them.
//
// Several of these are cryptographic BY MECHANISM yet are governance BY DUTY,
// which is precisely why the classification is declared rather than sniffed
// from the action verb:
//
//   - seal:unseal / seal:seal / seal:rotate_root_key / seal:rekey /
//     seal:generate_recovery / seal:initialize_shamir reconstruct, re-derive
//     or re-split the barrier key. That is module lifecycle — the operation
//     FIPS 140-3 assigns to the Security Officer — not the module performing
//     a primitive on a requester's data.
//   - ceremony:sign_csr signs a Security Officer's login-certificate CSR with
//     the cluster CA, and certs:issue signs a certificate: issuance is a
//     governance decision about identity, and the Security Officer is the
//     identity authority.
//   - keys:import / keys:export are key entry and key output, the Crypto
//     Officer's key-management duty. They confer no ability to compute with a
//     key inside the module.
//   - escrow:create / escrow:recover / escrow:list / escrow:revoke move
//     wrapped key material to and from an external custodian (KMIP, a
//     federation agent) — key entry/output again, just across a trust
//     boundary rather than to a local file.
func registerGovernanceDuties() {
	RegisterDuty(DutyGovernance,
		// Barrier / seal lifecycle (SO-exclusive).
		SealBootstrap, SealUnseal, SealSeal,
		SealStatus, SealRotateRootKey, SealRekey,
		SealGenerateRecovery,
		SealInitializeShamir,
		SealStoreManage,
		// Share-holder registry.
		SealOfficerRegister, SealOfficerList, SealOfficerRevoke,
		// Shamir ceremony (SO-exclusive).
		CeremonyInitialize, CeremonySignCSR, CeremonyStatus,
		// Certificate administration.
		CertsIssue, CertsEnroll, CertsDelegate, CertsRevoke,
		CertsList, CertsRead,
		// Trust anchors: which outside CAs vouch for this tenant's logins.
		TrustAnchorsAdd, TrustAnchorsList, TrustAnchorsRemove,
		// Role and permission administration.
		RolesCreate, RolesRead, RolesUpdate,
		RolesDelete, RolesList, RolesAssign,
		RolesUnassign, PermissionsList,
		// IAM groups: granted exactly as their roles:* counterparts.
		GroupsCreate, GroupsRead, GroupsUpdate,
		GroupsDelete, GroupsList, GroupsAddMember,
		GroupsRemoveMember,
		// Service principals: granted exactly as their users:* counterparts.
		ServicePrincipalsCreate, ServicePrincipalsRead, ServicePrincipalsList,
		ServicePrincipalsDisable, ServicePrincipalsDelete,
		ServicePrincipalsBindCredential, ServicePrincipalsUnbindCredential,
		// User administration.
		UsersCreate, UsersRead, UsersUpdate, UsersRecordLogin,
		UsersDelete, UsersList, UsersEnable,
		UsersDisable, UsersSuspend, UsersUnsuspend, UsersInvite,
		// Tenant administration.
		TenantsCreate, TenantsRead, TenantsUpdate,
		TenantsDelete, TenantsList, TenantsSetRegistration, TenantsSetEnrollment,
		TenantsSetIsolation, TenantsSetEntitlements, TenantsSetStatus,
		// Key lifecycle — creation, rotation, destruction, inventory, and key
		// entry/output. Never key use: the crypto verbs of the same family are
		// declared DutyCryptoUse above. keys:rotate is declared here even
		// though the Security Officer is not granted it, so that every verb of
		// the keys family carries a classification (pinned by
		// TestBuiltInDuties_KeyFamiliesFullyClassified).
		KeysCreate, KeysRotate, KeysDelete, KeysList, KeysGet,
		KeysImport, KeysExport,
		// Key escrow: entrusting wrapped key material to an external KMIP
		// server or federation agent, and reconstructing it back. Key entry
		// and key output by another name, so it sits with keys:import /
		// keys:export rather than with the cryptographic primitives above.
		EscrowCreate, EscrowRecover, EscrowList, EscrowRevoke,
		// Hardware crypto backend inventory.
		BackendsList, BackendsRead,
		// PKCS#11 PIN management and PIV slot administration. Governance of
		// the token, not use of its keys (piv:use is DutyCryptoUse).
		PINRead, PINWrite,
		PIVRead, PIVWrite, PIVDelete,
		// Shared-password ownership override: a governance decision over a
		// record, not a cryptographic use.
		PasswordsOverrideOwnership,
		// Audit oversight and retention administration.
		AuditRead, AuditQuery, AuditDelete, AuditVerify, AuditVerifyReplicated,
		// Cluster and node control.
		AdminHealth, AdminStatus, AdminPeers,
		AdminAddMember, AdminRemoveMember,
		AdminSnapshot, AdminDrain, AdminCapabilities,
		// Authentication-factor lifecycle. Enrolling and revoking a factor is
		// identity governance; authfactor:challenge / authfactor:verify — the
		// login path that checks an assertion — are deliberately NOT declared
		// and so are not SO-grantable.
		AuthFactorEnroll, AuthFactorList, AuthFactorRevoke,
		// Certificate authority hierarchy: creating and retiring signing CAs.
		CACreate, CARead, CAList, CAUpdate,
		// ACME server administration: accounts, orders, and External Account
		// Bindings for the CA the Security Officer governs.
		ACMEAccountsRead, ACMEAccountsList, ACMEAccountsDisable,
		ACMEOrdersRead, ACMEOrdersList,
		ACMEEABRead, ACMEEABList,
		ACMEEABCreate, ACMEEABDelete,
	)
}
