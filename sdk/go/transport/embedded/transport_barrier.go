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

package embedded

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/holderwire"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/sealconv"
)

// Compile-time interface assertion.
var _ transport.BarrierClient = (*Transport)(nil)

// ---------------------------------------------------------------------------
// BarrierClient implementation
// ---------------------------------------------------------------------------

// BarrierInitialize initializes the cryptographic barrier with a single
// master key by delegating to the injected BarrierServicer. When the
// request supplies SOPin / UserPin and a pin.PINBackend has been injected
// via WithPINBackend, the PINs are persisted on the backend before the
// barrier is initialized.
func (t *Transport) BarrierInitialize(ctx context.Context, req *transport.BarrierInitializeRequest) error {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierInitialize")
	if err != nil {
		return err
	}
	if err := transport.RefuseConsumedPINs("BarrierInitialize", req); err != nil {
		return err
	}
	// BarrierInitialize is a sealed-window verb (pkg/api/sealedwindow.VerbBarrierInitialize): public on every transport's boot-time sealed listener, because an
	// embedded node has no IAM store to authenticate against while sealed.
	// It is gated by secret (passphrase/Shamir share set) the strategy verifies, not an RBAC permission.
	if t.barrierSvc == nil {
		return &NilServiceError{Service: "BarrierServicer"}
	}
	if err := service.ProvisionInitializePINs(ctx, t.barrierSvc, t.pinBackend, string(req.SOPin), string(req.UserPin)); err != nil {
		return delayed("BarrierInitialize", err)
	}
	return t.barrierSvc.BarrierInitialize(ctx, req.Secret)
}

// BarrierUnseal unseals the barrier using the master key by delegating
// to the injected BarrierServicer, then hands BackendPin, when the request
// carries one, to the program's receiver. A request that carries one is
// checked for seal:unseal first, on a sealed and on an open barrier alike.
func (t *Transport) BarrierUnseal(ctx context.Context, req *transport.BarrierUnsealRequest) error {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierUnseal")
	if err != nil {
		return err
	}
	if err := transport.RefuseConsumedPINs("BarrierUnseal", req); err != nil {
		return err
	}
	// BarrierUnseal is a sealed-window verb (pkg/api/sealedwindow.VerbBarrierUnseal): public on every transport's boot-time sealed listener, because an
	// embedded node has no IAM store to authenticate against while sealed.
	// It is gated by the unseal secret the barrier strategy verifies, not an RBAC permission.
	// A backend PIN is not the unseal's own business, and an open barrier
	// verifies no secret, so the caller of one is authorized.
	if len(req.BackendPin) != 0 && t.authMW != nil {
		if err := t.authMW.AuthorizeTenant(ctx, tenant.FromContext(ctx), permission.SealUnseal); err != nil {
			return err
		}
	}
	if t.barrierSvc == nil {
		return &NilServiceError{Service: "BarrierServicer"}
	}
	return service.UnsealWithBackendPin(ctx, t.barrierSvc, req.Secret, req.BackendPin)
}

// BarrierChangePassphrase implements transport.BarrierClient. It is gated
// by seal:rekey and the SO PIN: the caller must hold the permission, present
// the PIN bound by transport.WithSOPIN (refused when no pin.PINBackend is
// injected), AND present the current passphrase, which the barrier checks
// against the live root key.
func (t *Transport) BarrierChangePassphrase(ctx context.Context, req *transport.BarrierChangePassphraseRequest) error {
	ctx, err := t.admit(ctx, "BarrierChangePassphrase")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "BarrierChangePassphrase"); err != nil {
		return err
	}
	if t.barrierSvc == nil {
		return &NilServiceError{Service: "BarrierServicer"}
	}
	// The SO PIN bound by transport.WithSOPIN, verified exactly as the
	// network transports verify the one their request carries.
	soPIN, err := transport.ResolveSOPIN(ctx, "BarrierChangePassphrase", nil)
	if err != nil {
		return err
	}
	defer soPIN.Wipe()
	if err := pin.RequireSOPIN(ctx, t.pinBackend, string(soPIN)); err != nil {
		return delayed("BarrierChangePassphrase", err)
	}
	return t.barrierSvc.BarrierChangePassphrase(ctx, req.Current, req.Next)
}

// BarrierSeal transitions the barrier to the sealed state by delegating
// to the injected BarrierServicer.
func (t *Transport) BarrierSeal(ctx context.Context) error {
	ctx, err := t.admit(ctx, "BarrierSeal")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "BarrierSeal"); err != nil {
		return err
	}
	if t.barrierSvc == nil {
		return &NilServiceError{Service: "BarrierServicer"}
	}
	return t.barrierSvc.BarrierSeal(ctx)
}

// BarrierClusterUnseal clears a cluster-wide seal of the node barrier and
// returns its cluster seal state. It unseals nothing.
func (t *Transport) BarrierClusterUnseal(ctx context.Context) (*transport.ClusterSeal, error) {
	ctx, err := t.admit(ctx, "BarrierClusterUnseal")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierClusterUnseal"); err != nil {
		return nil, err
	}
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	report, err := t.barrierSvc.BarrierClusterUnseal(ctx)
	if err != nil {
		return nil, err
	}
	return sealconv.FromReport(report), nil
}

// BarrierStatus returns the current state of the cryptographic barrier
// by delegating to the injected BarrierServicer.
func (t *Transport) BarrierStatus(ctx context.Context) (*transport.BarrierStatusResponse, error) {
	ctx, err := t.admit(ctx, "BarrierStatus")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierStatus"); err != nil {
		return nil, err
	}
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	info, err := t.barrierSvc.BarrierStatus(ctx)
	if err != nil {
		return nil, delayed("BarrierStatus", err)
	}
	resp := &transport.BarrierStatusResponse{
		Sealed:           info.Sealed,
		Initialized:      info.Initialized,
		Strategy:         info.Strategy,
		HardwareBacked:   info.HardwareBacked,
		ShamirThreshold:  info.ShamirThreshold,
		ShamirTotal:      info.ShamirTotal,
		ClusterSeal:      sealconv.FromReport(info.ClusterSeal),
		ClusterMigration: sealconv.MigrationFromReport(info.ClusterMigration),
		SealDisabled:     info.SealDisabled,
	}
	if !info.InitializedAt.IsZero() {
		resp.InitializedAt = info.InitializedAt.Format(time.RFC3339)
	}
	return resp, nil
}

// BarrierInitializeShamir initializes the barrier under Shamir custody,
// distributing one sealed envelope to each enrolled unseal-key holder, by
// delegating to the injected BarrierServicer. When the request supplies SOPin / UserPin
// and a pin.PINBackend has been injected via WithPINBackend, the PINs
// are persisted on the backend before initialization.
func (t *Transport) BarrierInitializeShamir(ctx context.Context, req *transport.BarrierInitializeShamirRequest) (*transport.BarrierInitializeShamirResponse, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierInitializeShamir")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("BarrierInitializeShamir", req); err != nil {
		return nil, err
	}
	// BarrierInitializeShamir is a sealed-window verb (pkg/api/sealedwindow.VerbShamirInitialize): public on every transport's boot-time sealed listener, because an
	// embedded node has no IAM store to authenticate against while sealed.
	// It is gated by the SO/user PINs ProvisionInitializePINs verifies, not an RBAC permission.
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	if err := service.ProvisionInitializePINs(ctx, t.barrierSvc, t.pinBackend, string(req.SOPin), string(req.UserPin)); err != nil {
		return nil, delayed("BarrierInitializeShamir", err)
	}
	info, err := t.barrierSvc.BarrierInitializeShamir(ctx, req.Threshold, req.TotalShares, seal.FactorPolicy(req.Policy))
	if err != nil {
		return nil, delayed("BarrierInitializeShamir", err)
	}
	return &transport.BarrierInitializeShamirResponse{
		ShareCount:  info.ShareCount,
		Threshold:   info.Threshold,
		TotalShares: info.TotalShares,
	}, nil
}

// BarrierGenerateRecoveryKeys generates recovery keys for disaster recovery
// by delegating to the injected BarrierServicer. SO PIN verification is
// enforced when a pin.PINBackend is injected and has a SO PIN set.

// embeddedMigrationAcceptWindow bounds how long BarrierEnableEncryption waits
// for EncryptionMigrator.EnableEncryption to return before giving up on
// delivering its outcome synchronously. Mirrors migrationAcceptWindow /
// grpcMigrationAcceptWindow / quicMigrationAcceptWindow /
// barrierEnableEncryptionMigrationAcceptWindow on the REST/gRPC/QUIC/MCP
// transports -- see the REST doc comment (pkg/api/rest/handlers_barrier.go)
// for the full rationale: every synchronously-knowable rejection returns
// well within this window, before the destructive Quiesce phase (which for
// a system-scope migration tears down and rebuilds this in-process node's
// own data plane) ever runs.
const embeddedMigrationAcceptWindow = 750 * time.Millisecond

// BarrierEnableEncryption migrates a previously-unencrypted barrier to a
// keyed strategy by delegating to the injected EncryptionMigrator (see
// WithEncryptionMigrator). Like the REST/gRPC/Unix/QUIC/MCP handlers it
// validates synchronously, then invokes the migrator and races its result
// against embeddedMigrationAcceptWindow: a synchronous rejection is returned
// to the caller as a real error, while a migration still running once the
// window elapses is acknowledged with "migration_started"; the caller polls
// BarrierStatus.
//
// When no EncryptionMigrator is configured (a composer that never wired one,
// standalone mode) it refuses with the same service.ErrMigrationProviderUnavailable
// every other transport uses for that state, rather than the transport-
// specific NotImplementedError this method returned unconditionally before
// sdk/go/node started wiring its own migrator through here.
func (t *Transport) BarrierEnableEncryption(ctx context.Context, req *transport.BarrierEnableEncryptionRequest) (*transport.BarrierEnableEncryptionResponse, error) {
	ctx, err := t.admit(ctx, "BarrierEnableEncryption")
	if err != nil {
		return nil, err
	}

	// The operation is identity-gated: which permission authorizes the call
	// depends on the barrier the request names, so it is decided here,
	// before anything else. No tenant named is the node's own barrier, a
	// platform-operator act under seal:enable_encryption; a named tenant is
	// that tenant's barrier, authorized under tenant_barrier:enable_encryption
	// for THAT tenant, exactly like every other tenant-barrier operation.
	scope := service.BarrierScope{Kind: service.ScopeSystem}
	target, perm := tenantid.System, permission.SealEnableEncryption
	if req.TenantID != "" {
		scope = service.BarrierScope{Kind: service.ScopeTenant, TenantID: req.TenantID}
		target, perm = req.TenantID, permission.TenantBarrierEnableEncryption
	}
	if err := t.authorizeTenantTarget(ctx, target, perm); err != nil {
		return nil, err
	}
	if t.encMigrator == nil {
		return nil, service.ErrMigrationProviderUnavailable
	}

	mechanism := seal.MechanismSwap
	if req.Mechanism == string(seal.MechanismInPlace) {
		mechanism = seal.MechanismInPlace
	}
	availability := seal.AvailabilityQuiesced
	if req.Availability == string(seal.AvailabilityOnline) {
		availability = seal.AvailabilityOnline
	}

	// The request's passphrase is copied into protected memory, and the
	// migration reads only that credential. The decoded copy is wiped when
	// this call returns, not at once: a follower forwards the unchanged
	// request to the leader, and a wiped passphrase would seal the leader's
	// barrier under zeros.
	creds, err := seal.CredentialsFor(ctx, req.Passphrase)
	defer secure.Wipe(req.Passphrase)
	if err != nil {
		return nil, delayed("BarrierEnableEncryption", err)
	}
	opts := seal.MigrationOptions{
		TargetStrategy:  seal.StrategyID(req.Strategy),
		Mechanism:       mechanism,
		Availability:    availability,
		Credentials:     creds,
		ShamirThreshold: req.ShamirThreshold,
		ShamirTotal:     req.ShamirTotal,
	}
	if err := opts.Validate(); err != nil {
		seal.DestroyCredentials(creds)
		return nil, delayed("BarrierEnableEncryption", err)
	}

	// The migration runs on the request's context without its cancellation:
	// the request context is cancelled once this call returns, and the
	// migration must continue independent of its lifetime, while still
	// carrying the request's values (the caller's identity and tenant), as
	// on every transport.
	migrationCtx := context.WithoutCancel(ctx)
	migrator := t.encMigrator
	resultCh := make(chan error, 1)
	go func() {
		// The migration OWNS the credential from here: it outlives this
		// call, so destroying it here would pull the passphrase out from
		// under a running migration. The destroy belongs to the last
		// reader, and that is this goroutine.
		defer seal.DestroyCredentials(creds)
		resultCh <- migrator.EnableEncryption(migrationCtx, scope, opts)
	}()

	select {
	case err := <-resultCh:
		if err != nil {
			// A follower forwards the identical request to the system-shard
			// leader when the embedding is configured to forward
			// (WithReplicaForwarding), as CeremonyInitialize does; otherwise
			// the refusal names the leader (node parity).
			var notLeader *service.NotLeaderError
			if errors.As(err, &notLeader) {
				if remote, ok := t.forwardAdminTo(ctx, notLeader, notLeader.LeaderAddress); ok {
					return remote.BarrierEnableEncryption(ctx, req)
				}
			}
			return nil, delayed("BarrierEnableEncryption", err)
		}
		// Completed within the window with no error: an unusually fast
		// migration (e.g. an empty barrier) already finished. Fall through
		// and report "migration_started" -- BarrierStatus already reflects
		// the committed strategy, so the wording is accurate either way.
	case <-time.After(embeddedMigrationAcceptWindow):
		// Still running past acceptance: no caller is left to deliver the
		// eventual outcome to, so only log it.
		go func() {
			if err := <-resultCh; err != nil {
				slog.Error("enable-encryption migration failed",
					slog.String("scope", string(scope.Kind)),
					slog.String("tenant", scope.TenantID),
					slog.String("strategy", string(opts.TargetStrategy)),
					slog.Any("error", err))
			}
		}()
	}

	return &transport.BarrierEnableEncryptionResponse{
		Status: "migration_started",
		Scope:  string(scope.Kind),
	}, nil
}

func (t *Transport) BarrierGenerateRecoveryKeys(ctx context.Context, req *transport.BarrierGenerateRecoveryKeysRequest) (*transport.BarrierRecoveryKeysResponse, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierGenerateRecoveryKeys")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("BarrierGenerateRecoveryKeys", req); err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierGenerateRecoveryKeys"); err != nil {
		return nil, err
	}
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	if err := pin.RequireSOPIN(ctx, t.pinBackend, string(req.SOPin)); err != nil {
		return nil, delayed("BarrierGenerateRecoveryKeys", err)
	}
	info, err := t.barrierSvc.BarrierGenerateRecoveryKeys(ctx, req.Threshold, seal.FactorPolicy(req.Policy))
	if err != nil {
		return nil, delayed("BarrierGenerateRecoveryKeys", err)
	}
	return &transport.BarrierRecoveryKeysResponse{
		ShareCount: info.ShareCount,
		Threshold:  info.Threshold,
		Total:      info.Total,
	}, nil
}

// BarrierDeleteRecoveryKeys deletes all stored recovery keys by delegating
// to the injected BarrierServicer.
func (t *Transport) BarrierDeleteRecoveryKeys(ctx context.Context) error {
	ctx, err := t.admit(ctx, "BarrierDeleteRecoveryKeys")
	if err != nil {
		return err
	}
	if err := t.authorize(ctx, "BarrierDeleteRecoveryKeys"); err != nil {
		return err
	}
	if t.barrierSvc == nil {
		return &NilServiceError{Service: "BarrierServicer"}
	}
	return t.barrierSvc.BarrierDeleteRecoveryKeys(ctx)
}

// BarrierHasRecoveryKeys checks whether recovery keys have been generated
// by delegating to the injected BarrierServicer.
func (t *Transport) BarrierHasRecoveryKeys(ctx context.Context) (*transport.BarrierHasRecoveryKeysResponse, error) {
	ctx, err := t.admit(ctx, "BarrierHasRecoveryKeys")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierHasRecoveryKeys"); err != nil {
		return nil, err
	}
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	hasKeys, err := t.barrierSvc.BarrierHasRecoveryKeys(ctx)
	if err != nil {
		return nil, delayed("BarrierHasRecoveryKeys", err)
	}
	return &transport.BarrierHasRecoveryKeysResponse{HasKeys: hasKeys}, nil
}

// ---------------------------------------------------------------------------
// Request dispatch handlers
// ---------------------------------------------------------------------------

func handleBarrierInitialize(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.BarrierInitializeRequest)
	if !ok {
		return &InvalidRequestError{Method: "BarrierInitialize"}
	}
	return t.BarrierInitialize(ctx, r)
}

func handleBarrierUnseal(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.BarrierUnsealRequest)
	if !ok {
		return &InvalidRequestError{Method: "BarrierUnseal"}
	}
	return t.BarrierUnseal(ctx, r)
}

func handleBarrierChangePassphrase(ctx context.Context, t *Transport, req, _ any) error {
	r, ok := req.(*transport.BarrierChangePassphraseRequest)
	if !ok {
		return &InvalidRequestError{Method: "BarrierChangePassphrase"}
	}
	return t.BarrierChangePassphrase(ctx, r)
}

func handleBarrierSeal(ctx context.Context, t *Transport, _, _ any) error {
	return t.BarrierSeal(ctx)
}

func handleBarrierStatus(ctx context.Context, t *Transport, _, resp any) error {
	result, err := t.BarrierStatus(ctx)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.BarrierStatusResponse); ok {
		*out = result
	}
	return nil
}

func handleBarrierInitializeShamir(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*transport.BarrierInitializeShamirRequest)
	if !ok {
		return &InvalidRequestError{Method: "BarrierInitializeShamir"}
	}
	result, err := t.BarrierInitializeShamir(ctx, r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.BarrierInitializeShamirResponse); ok {
		*out = result
	}
	return nil
}

func handleBarrierGenerateRecoveryKeys(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*transport.BarrierGenerateRecoveryKeysRequest)
	if !ok {
		return &InvalidRequestError{Method: "BarrierGenerateRecoveryKeys"}
	}
	result, err := t.BarrierGenerateRecoveryKeys(ctx, r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.BarrierRecoveryKeysResponse); ok {
		*out = result
	}
	return nil
}

func handleBarrierHasRecoveryKeys(ctx context.Context, t *Transport, _, resp any) error {
	result, err := t.BarrierHasRecoveryKeys(ctx)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.BarrierHasRecoveryKeysResponse); ok {
		*out = result
	}
	return nil
}

func handleBarrierDeleteRecoveryKeys(ctx context.Context, t *Transport, _, _ any) error {
	return t.BarrierDeleteRecoveryKeys(ctx)
}

// ---------------------------------------------------------------------------
// Conversion helpers

// ---------------------------------------------------------------------------
// Share holders (Security Officers and key custodians)
// ---------------------------------------------------------------------------

// barrierService returns the injected BarrierServicer, or the typed refusal
// when the transport is closed or none was injected.
func (t *Transport) barrierService() (service.BarrierServicer, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if t.barrierSvc == nil {
		return nil, &NilServiceError{Service: "BarrierServicer"}
	}
	return t.barrierSvc, nil
}

// registerHolder enrols a holder of domain.
func (t *Transport) registerHolder(ctx context.Context, domain seal.QuorumDomain, req *transport.OfficerRegisterRequest) (*transport.OfficerRegisterResponse, error) {
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("registerHolder", err)
	}
	result, err := svc.BarrierOfficerRegister(ctx, domain, holderwire.RegisterFrom(req))
	if err != nil {
		return nil, delayed("registerHolder", err)
	}
	return holderwire.RegisterTo(result), nil
}

// OfficerRegister enrols a share holder of the unseal key.
func (t *Transport) OfficerRegister(ctx context.Context, req *transport.OfficerRegisterRequest) (*transport.OfficerRegisterResponse, error) {
	ctx, err := t.admit(ctx, "OfficerRegister")
	if err != nil {
		return nil, err
	}
	// OfficerRegister is a sealed-window verb (pkg/api/sealedwindow.VerbOfficerRegister): public on every transport's boot-time sealed listener, because an
	// embedded node has no IAM store to authenticate against while sealed.
	// It is gated by the CA trust-on-first-use registration the sealed-window listener grants anonymously.
	return t.registerHolder(ctx, seal.DomainUnseal, req)
}

// RecoveryOfficerRegister enrols a holder of the recovery key.
func (t *Transport) RecoveryOfficerRegister(ctx context.Context, req *transport.OfficerRegisterRequest) (*transport.OfficerRegisterResponse, error) {
	ctx, err := t.admit(ctx, "RecoveryOfficerRegister")
	if err != nil {
		return nil, err
	}
	// RecoveryOfficerRegister is a sealed-window verb (pkg/api/sealedwindow.VerbRecoveryOfficerRegister): public on every transport's boot-time sealed listener, because an
	// embedded node has no IAM store to authenticate against while sealed.
	// It is gated by the CA trust-on-first-use registration the sealed-window listener grants anonymously.
	return t.registerHolder(ctx, seal.DomainRecovery, req)
}

// OfficerList lists the unseal key's holders and their claim state.
func (t *Transport) OfficerList(ctx context.Context) ([]*transport.OfficerStatus, error) {
	ctx, err := t.admit(ctx, "OfficerList")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "OfficerList"); err != nil {
		return nil, err
	}
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("OfficerList", err)
	}
	officers, err := svc.BarrierOfficerList(ctx, seal.DomainUnseal)
	if err != nil {
		return nil, delayed("OfficerList", err)
	}
	return holderwire.StatusesTo(officers), nil
}

// claimBegin issues a claim nonce to a holder of domain, who must present
// its certificate on ctx.
func (t *Transport) claimBegin(ctx context.Context, domain seal.QuorumDomain, req *transport.ShareClaimBeginRequest) (*transport.ShareClaimBeginResponse, error) {
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("claimBegin", err)
	}
	if err := t.limitHolderAct(ctx, "claimBegin", barrierScopeKey(string(domain))); err != nil {
		return nil, err
	}
	ctx, thumbprint := claimContext(ctx)
	challenge, err := svc.BarrierShareClaimBegin(ctx, domain, req.Username, thumbprint)
	if err != nil {
		return nil, delayed("claimBegin", err)
	}
	return &transport.ShareClaimBeginResponse{NonceHex: challenge.NonceHex, ExpiresAt: challenge.ExpiresAt}, nil
}

// claimComplete delivers a holder's sealed envelope exactly once.
func (t *Transport) claimComplete(ctx context.Context, domain seal.QuorumDomain, req *transport.ShareClaimCompleteRequest) (*transport.ShareClaimCompleteResponse, error) {
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("claimComplete", err)
	}
	if err := t.limitHolderAct(ctx, "claimComplete", barrierScopeKey(string(domain))); err != nil {
		return nil, err
	}
	ctx, thumbprint := claimContext(ctx)
	result, err := svc.BarrierShareClaimComplete(ctx, domain, req.Username, req.NonceHex, req.Signature, thumbprint)
	if err != nil {
		return nil, delayed("claimComplete", err)
	}
	return &transport.ShareClaimCompleteResponse{ShareIndex: result.ShareIndex, Envelope: result.Envelope}, nil
}

// ShareClaimBegin issues a claim nonce to an unseal-key holder.
// IdentityGated: an authenticated caller is required (requireIdentity),
// rate limited and audited exactly as permission.IdentityGated is on every
// network transport; the holder's BINDING authorization is the certificate
// or in-process claim claimContext resolves, which requireIdentity does
// not replace.
func (t *Transport) ShareClaimBegin(ctx context.Context, req *transport.ShareClaimBeginRequest) (*transport.ShareClaimBeginResponse, error) {
	ctx, err := t.admit(ctx, "ShareClaimBegin")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "ShareClaimBegin", Err: &transport.NilRequestError{}}
	}
	return t.claimBegin(ctx, seal.DomainUnseal, req)
}

// ShareClaimComplete delivers an unseal-key holder's sealed envelope once.
// IdentityGated -- see ShareClaimBegin's doc comment.
func (t *Transport) ShareClaimComplete(ctx context.Context, req *transport.ShareClaimCompleteRequest) (*transport.ShareClaimCompleteResponse, error) {
	ctx, err := t.admit(ctx, "ShareClaimComplete")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "ShareClaimComplete", Err: &transport.NilRequestError{}}
	}
	return t.claimComplete(ctx, seal.DomainUnseal, req)
}

// RecoveryShareClaimBegin issues a claim nonce to a recovery holder.
// IdentityGated -- see ShareClaimBegin's doc comment.
func (t *Transport) RecoveryShareClaimBegin(ctx context.Context, req *transport.ShareClaimBeginRequest) (*transport.ShareClaimBeginResponse, error) {
	ctx, err := t.admit(ctx, "RecoveryShareClaimBegin")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "RecoveryShareClaimBegin", Err: &transport.NilRequestError{}}
	}
	return t.claimBegin(ctx, seal.DomainRecovery, req)
}

// RecoveryShareClaimComplete delivers a recovery holder's envelope once.
// IdentityGated -- see ShareClaimBegin's doc comment.
func (t *Transport) RecoveryShareClaimComplete(ctx context.Context, req *transport.ShareClaimCompleteRequest) (*transport.ShareClaimCompleteResponse, error) {
	ctx, err := t.admit(ctx, "RecoveryShareClaimComplete")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "RecoveryShareClaimComplete", Err: &transport.NilRequestError{}}
	}
	return t.claimComplete(ctx, seal.DomainRecovery, req)
}

// BarrierQuorumBegin issues the factor challenge a holder answers.
// IdentityGated: no RBAC PERMISSION gates a quorum challenge -- a holder's
// BINDING authorization is the factor it presents, not an RBAC role -- but
// an authenticated caller is required (requireIdentity), rate limited and
// audited, exactly as permission.IdentityGated is on every network
// transport. ctx carries no claimContext marking here: that marker exists
// for the share-CLAIM handshake's certificate-binding fallback
// (pkg/ceremony.claimCertificate), which the quorum handshake never reads,
// so marking ctx for it was a no-op.
func (t *Transport) BarrierQuorumBegin(ctx context.Context, req *transport.QuorumBeginRequest) (*transport.QuorumChallenge, error) {
	ctx, err := t.admit(ctx, "BarrierQuorumBegin")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("BarrierQuorumBegin", err)
	}
	challenge, err := svc.BarrierQuorumBegin(ctx, holderwire.BeginFrom(req))
	if err != nil {
		return nil, delayed("BarrierQuorumBegin", err)
	}
	return holderwire.ChallengeTo(challenge), nil
}

// BarrierQuorumSubmit submits one authenticated holder's share.
// IdentityGated -- see BarrierQuorumBegin's doc comment. The submission's
// provenance thumbprint is read directly from ctx's TLS state (when a
// connection carries one) rather than through claimContext, for the same
// reason BarrierQuorumBegin carries no claimContext marking.
func (t *Transport) BarrierQuorumSubmit(ctx context.Context, req *transport.QuorumSubmitRequest) (*transport.QuorumOutcome, error) {
	ctx, err := t.admit(ctx, "BarrierQuorumSubmit")
	if err != nil {
		return nil, err
	}
	if err := t.requireIdentity(ctx); err != nil {
		return nil, err
	}
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("BarrierQuorumSubmit", err)
	}
	out, err := svc.BarrierQuorumSubmit(ctx, holderwire.SubmitFrom(req, quorumThumbprint(ctx)))
	if err != nil {
		return nil, delayed("BarrierQuorumSubmit", err)
	}
	return holderwire.OutcomeTo(out), nil
}

// BarrierRekeyStart opens a rekey round under SO PIN authorization.
func (t *Transport) BarrierRekeyStart(ctx context.Context, req *transport.RekeyStartRequest) (*transport.QuorumRound, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierRekeyStart")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("BarrierRekeyStart", req); err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierRekeyStart"); err != nil {
		return nil, err
	}
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("BarrierRekeyStart", err)
	}
	round, err := svc.BarrierRekeyStart(ctx, seal.QuorumDomain(req.Domain), req.Threshold, seal.FactorPolicy(req.Policy), string(req.SOPin))
	if err != nil {
		return nil, delayed("BarrierRekeyStart", err)
	}
	return holderwire.RoundTo(round), nil
}

// BarrierOfficerRevoke revokes a holder through a quorum-gated rekey, under
// SO PIN authorization.
func (t *Transport) BarrierOfficerRevoke(ctx context.Context, req *transport.OfficerRevokeRequest) (*transport.QuorumRound, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "BarrierOfficerRevoke")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("BarrierOfficerRevoke", req); err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "BarrierOfficerRevoke"); err != nil {
		return nil, err
	}
	svc, err := t.barrierService()
	if err != nil {
		return nil, delayed("BarrierOfficerRevoke", err)
	}
	round, err := svc.BarrierOfficerRevoke(ctx, seal.QuorumDomain(req.Domain), req.Username, req.Threshold, string(req.SOPin))
	if err != nil {
		return nil, delayed("BarrierOfficerRevoke", err)
	}
	return holderwire.RoundTo(round), nil
}

// ---------------------------------------------------------------------------

// WithBarrierService injects a BarrierServicer into the transport.
func WithBarrierService(svc service.BarrierServicer) Option {
	return func(t *Transport) {
		t.barrierSvc = svc
	}
}

// WithEncryptionMigrator injects the EncryptionMigrator BarrierEnableEncryption
// delegates to, mirroring server.WithEncryptionMigrator on the network
// transports (REST/gRPC/Unix/QUIC/MCP). When nil (the default) or omitted,
// BarrierEnableEncryption refuses with service.ErrMigrationProviderUnavailable.
//
// A composer (sdk/go/node) that wants EnableEncryption reachable through this
// transport should pass an adapter that resolves to its OWN live migrator on
// every call rather than a value captured once at construction time: a
// system-scope migration recycles the data plane in process, and the
// migrator backing it can be rebuilt across that recycle.
func WithEncryptionMigrator(m service.EncryptionMigrator) Option {
	return func(t *Transport) {
		t.encMigrator = m
	}
}

// WithPINBackend injects the canonical pin.PINBackend used by the
// embedded transport's barrier handlers to provision SO PIN / User PIN
// on initialize and to verify the SO PIN on seal, recovery generation, rekey
// start and holder revocation. Without one those operations fail closed with
// pin.ErrBackendNotConfigured. The backend is decorated with the SO PIN
// lockout (pin.NewLockoutBackend, idempotent) when the option is built.
func WithPINBackend(backend pin.PINBackend) Option {
	locked := pin.NewLockoutBackend(backend)
	return func(t *Transport) {
		t.pinBackend = locked
	}
}
