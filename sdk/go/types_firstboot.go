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

package sdk

import "github.com/jeremyhahn/go-qrdb/pkg/firstboot"

// First-boot bootstrap re-exports. This is the canonical admin/roles/tenant +
// admin-mTLS bootstrap surface for SDK consumers. Higher-level projects
// (xkms, quicbaas, platform) drive first-boot via these, never importing
// pkg/firstboot directly.
type (
	// FirstBootDependencies is the seam set first-boot needs: store adapters
	// (TenantCreator/UserCreator/RoleCreator), the admin-mTLS CA seams
	// (CertProvider for Path A, CertSigner for Path B), the CertBinder store
	// seam, and a logger.
	FirstBootDependencies = firstboot.Dependencies
	// FirstBootResult reports what first-boot created (incl. AdminCertThumbprint).
	FirstBootResult = firstboot.Result

	// CertProvider is admin-mTLS Path A: generate-and-distribute (xkms TrustedCA).
	CertProvider = firstboot.CertProvider
	// CertSigner is admin-mTLS Path B: CSR-sign (xkms TrustedCA).
	CertSigner = firstboot.CertSigner
	// CertBinder is the store seam that pins the admin cert's SPKI thumbprint
	// to the admin user; the consumer's user store implements it.
	CertBinder = firstboot.CertBinder

	// TenantCreator/UserCreator/RoleCreator are the store-adapter seams.
	FirstBootTenantCreator = firstboot.TenantCreator
	FirstBootUserCreator   = firstboot.UserCreator
	FirstBootRoleCreator   = firstboot.RoleCreator
)

// FirstBootInitialize runs the canonical first-boot path (idempotent): system
// tenant + built-in roles + admin user + admin-mTLS (Path A or B) + SPKI binding.
var FirstBootInitialize = firstboot.Initialize

// The auth.mtls_binding_policy "required" boot check (go-qrdb#517).
type (
	// FirstBootAdminLookup is the read surface VerifyAdminCertBinding needs,
	// and what FirstBootDependencies.Users must also implement for first-boot
	// to verify an existing admin under the "required" posture.
	FirstBootAdminLookup = firstboot.AdminLookup
	// AdminCertBindingRequiredError is the boot refusal under "required":
	// the bootstrap admin could not log in by certificate.
	AdminCertBindingRequiredError = firstboot.AdminCertBindingRequiredError
	// AdminCertBindingReason says why.
	AdminCertBindingReason = firstboot.AdminCertBindingReason
	// AdminLookupError reports that the admin could not be read to decide.
	AdminLookupError = firstboot.AdminLookupError
)

// The AdminCertBindingReason values.
const (
	AdminBindingNoBinder     = firstboot.AdminBindingNoBinder
	AdminBindingNone         = firstboot.AdminBindingNone
	AdminBindingAllExpired   = firstboot.AdminBindingAllExpired
	AdminBindingMissing      = firstboot.AdminBindingMissing
	AdminBindingUnverifiable = firstboot.AdminBindingUnverifiable
)

// VerifyAdminCertBinding is the check a composer that selects
// auth.mtls_binding_policy "required" runs at boot, after first-boot, and on
// whose error it refuses to boot.
var VerifyAdminCertBinding = firstboot.VerifyAdminCertBinding

// VerifyAdminCertBindingWithin is the boot-time form: it retries a lookup
// that fails until timeout (use AdminBindingLookupTimeout) and returns any
// verdict at once. Call it with a linearizable user store.
var VerifyAdminCertBindingWithin = firstboot.VerifyAdminCertBindingWithin

// AdminBindingLookupTimeout is the bounded boot-time wait the daemon and the
// SDK node use.
const AdminBindingLookupTimeout = firstboot.AdminBindingLookupTimeout
