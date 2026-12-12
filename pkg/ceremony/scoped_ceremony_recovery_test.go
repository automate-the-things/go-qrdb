package ceremony

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// tenantRecoveryEnv is a system-managed tenant barrier (no Shamir unseal
// domain) with its tenant ceremony service, as TenantService builds it:
// the service's holder records live in the barrier itself.
type tenantRecoveryEnv struct {
	t       *testing.T
	deps    HolderDeps
	barrier *seal.StorageBarrier
	svc     *ScopedCeremonyService
}

func newTenantRecoveryEnv(t *testing.T) *tenantRecoveryEnv {
	t.Helper()
	ctx := context.Background()
	b, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenant/root-key"}, seal.NewNoneStrategy())
	require.NoError(t, err)
	require.NoError(t, b.Initialize(ctx, seal.MustCredentials(ctx, []byte("node-password"))))
	e := &tenantRecoveryEnv{t: t, deps: HolderDeps{TrustDomain: testTrustDomain, CA: testCA(t), Factors: testFactors(t)}, barrier: b}
	e.svc = e.service(b)
	return e
}

func (e *tenantRecoveryEnv) service(b *seal.StorageBarrier) *ScopedCeremonyService {
	e.t.Helper()
	svc, err := NewTenantCeremonyService("acme", b, e.deps, testLogger())
	require.NoError(e.t, err)
	b.SetCeremonyDistributor(svc)
	b.SetHolderVerifier(svc)
	return svc
}

func (e *tenantRecoveryEnv) registerAndClaim(holders ...*testHolder) {
	e.t.Helper()
	ctx := context.Background()
	for _, h := range holders {
		res, err := e.svc.RegisterRecoveryOfficer(ctx, h.request("admin"))
		require.NoError(e.t, err, h.username)
		h.recordCert(e.t, res.CertPEM)
	}
	_, err := e.svc.GenerateRecoveryKeys(ctx, e.barrier, 2, "")
	require.NoError(e.t, err)
	for _, h := range holders {
		ch, err := e.svc.BeginClaimRecoveryShare(ctx, h.username, h.thumb)
		require.NoError(e.t, err, h.username)
		sig, err := SignShareClaim(h.certKey, TenantRecoveryClaimLabel("acme"), h.username, ch.Nonce)
		require.NoError(e.t, err)
		res, err := e.svc.CompleteClaimRecoveryShare(ctx, h.username, hex.EncodeToString(ch.Nonce), sig, h.thumb)
		require.NoError(e.t, err, h.username)
		h.envelope = res.Envelope
	}
}

func submitRecovery(t *testing.T, svc *ScopedCeremonyService, b *seal.StorageBarrier, h *testHolder) (*seal.QuorumOutcome, error) {
	t.Helper()
	ctx := context.Background()
	ch, err := svc.BeginQuorum(ctx, b, seal.OpRecover, h.username, "")
	if err != nil {
		return nil, err
	}
	return b.SubmitHolderShare(ctx, &seal.HolderSubmission{
		Domain: seal.DomainRecovery,
		Op:     seal.OpRecover,
		Holder: h.username,
		Proof:  seal.HolderProof{ChallengeID: ch.ChallengeID, Factor: ch.Factor, Response: h.answer(t, ch)},
		Share:  h.openShare(t),
	})
}

// A tenant barrier's recovery holders are registered and claimed through
// its tenant ceremony service, the recovery keyring it exports opens on a
// fresh barrier, and the holders' recovery quorum unseals it there.
func TestTenantRecovery_HoldersRecoverAnImportedKeyring(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	r1, r2, r3 := newHolder(t, "rec-1", seal.RoleCustodian), newHolder(t, "rec-2", seal.RoleCustodian), newHolder(t, "rec-3", seal.RoleCustodian)
	e.registerAndClaim(r1, r2, r3)

	unseal, err := e.svc.ListOfficers(ctx)
	require.NoError(t, err)
	assert.Empty(t, unseal, "recovery holders are not unseal holders")
	recovery, err := e.svc.ListRecoveryOfficers(ctx)
	require.NoError(t, err)
	assert.Len(t, recovery, 3)

	ct, err := e.barrier.Encrypt([]byte("tenant row"))
	require.NoError(t, err)
	blob, err := e.barrier.ExportRecoveryKeyring(ctx)
	require.NoError(t, err)

	dst, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenant/root-key"}, seal.NewNoneStrategy())
	require.NoError(t, err)
	require.NoError(t, dst.ImportRecoveryKeyring(ctx, blob))
	require.True(t, dst.IsSealed())
	svc2 := e.service(dst)

	_, err = submitRecovery(t, svc2, dst, r1)
	require.NoError(t, err)
	out, err := submitRecovery(t, svc2, dst, r3)
	require.NoError(t, err)
	assert.True(t, out.Complete)
	require.False(t, dst.IsSealed(), "the recovery quorum did not unseal the imported tenant barrier")
	pt, err := dst.Decrypt(ct)
	require.NoError(t, err)
	assert.Equal(t, "tenant row", string(pt))
}

// A recovery quorum on a tenant with no recovery holders, and on a database
// barrier, which has no recovery domain, is refused with a typed error.
func TestTenantRecovery_RefusedWithoutRecoveryDomain(t *testing.T) {
	ctx := context.Background()
	e := newTenantRecoveryEnv(t)
	h := newHolder(t, "rec-1", seal.RoleCustodian)
	_, err := e.svc.BeginQuorum(ctx, e.barrier, seal.OpRecover, h.username, "")
	require.Error(t, err)
	_, err = e.svc.GenerateRecoveryKeys(ctx, e.barrier, 2, "")
	require.Error(t, err, "no recovery holders to split to")

	db, err := NewDatabaseCeremonyService("acme", "orders", seal.NewMemoryBackend(), e.deps, testLogger())
	require.NoError(t, err)
	_, err = db.RegisterRecoveryOfficer(ctx, h.request("admin"))
	var invalid *seal.QuorumOpInvalidError
	require.True(t, errors.As(err, &invalid), "database barrier recovery register = %v", err)
	require.True(t, errors.As(db.AdmitSubmission(ctx, seal.DomainRecovery), &invalid))
}
