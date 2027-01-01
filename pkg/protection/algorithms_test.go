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

package protection_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"log/slog"
	"strings"
	"testing"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony/ceremonytest"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

const tenantRootKeyPath = "root-key"

// liveTenants is a tenant service whose one tenant has the barrier the
// registry holds, under a strategy the tenant service would need a platform
// signature or enrolled holders to choose.
type liveTenants struct {
	registry *seal.BarrierRegistry
	strategy seal.StrategyID // reported in place of the live one, when set
}

func (l liveTenants) GetTenant(context.Context, string) (*tenant.TenantInfo, error) {
	return &tenant.TenantInfo{IsolationType: tenant.IsolationBarrier}, nil
}

func (l liveTenants) TenantBarrierStatus(_ context.Context, tenantID string) (*tenant.TenantBarrierStatus, error) {
	if l.strategy != "" {
		return &tenant.TenantBarrierStatus{Strategy: string(l.strategy)}, nil
	}
	own, err := l.registry.GetTenant(tenantID)
	if err != nil {
		return nil, err
	}
	return &tenant.TenantBarrierStatus{Strategy: string(own.Barrier().Status().Strategy)}, nil
}

type noStatements struct{}

func (noStatements) TenantInit(context.Context, string) (tenant.BarrierInitTerms, bool, error) {
	return tenant.BarrierInitTerms{}, false, nil
}

// failingBarriers is a registry whose tenant lookup fails.
type failingBarriers struct {
	*seal.BarrierRegistry
	err error
}

func (f failingBarriers) GetTenant(string) (*seal.TenantBarrier, error) { return nil, f.err }

// endingBarriers is a registry during whose tenant lookup the reader's context
// ends.
type endingBarriers struct {
	failingBarriers
	end context.CancelFunc
}

func (e endingBarriers) GetTenant(tenantID string) (*seal.TenantBarrier, error) {
	e.end()
	return e.failingBarriers.GetTenant(tenantID)
}

// openTenant registers acme's barrier over store with a new registry, as a
// process start does, and returns it with a reporter over that registry.
func openTenant(t *testing.T, node *seal.StorageBarrier, store seal.StorageBackend, strategy seal.SealingStrategy) (*seal.StorageBarrier, *protection.Reporter) {
	t.Helper()
	return openTenantSplit(t, node, store, strategy, 2, 3)
}

// openTenantSplit is openTenant on a node configured to split a key into
// total shares, threshold of which open it.
func openTenantSplit(t *testing.T, node *seal.StorageBarrier, store seal.StorageBackend, strategy seal.SealingStrategy, threshold, total int) (*seal.StorageBarrier, *protection.Reporter) {
	t.Helper()
	registry, err := seal.NewBarrierRegistry(slog.New(slog.DiscardHandler), node)
	require.NoError(t, err)
	own, err := registry.RegisterTenant(t.Context(), acme, store, seal.BarrierConfig{
		RootKeyPath: tenantRootKeyPath, DeploymentID: 1, Shamir: &seal.ShamirConfig{Threshold: threshold, TotalShares: total},
	}, strategy)
	require.NoError(t, err)
	return own.Barrier(), &protection.Reporter{
		NodeID: nodeID, Tenants: liveTenants{registry: registry}, InitBook: noStatements{}, NodeBarrier: node, Barriers: registry,
	}
}

// enrolHolder enrols name as a share holder with a P-256 certificate key. Its
// share is sealed to a key of the suite kem, or to the certificate's when kem
// is empty.
func enrolHolder(t *testing.T, holders *ceremony.ScopedCeremonyService, name, kem string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: pkix.Name{CommonName: name}}, key)
	require.NoError(t, err)
	req := ceremony.RegisterOfficerRequest{
		Username: name, Role: seal.RoleCustodian,
		CSRPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}),
	}
	if kem != "" {
		suite, err := keydelivery.LookupSuite(kem)
		require.NoError(t, err)
		recipient, err := suite.GenerateKey()
		require.NoError(t, err)
		req.EncryptionKey = &ceremony.EncryptionKeyEnrolment{KEM: kem, PublicKey: recipient.PublicKey().Bytes()}
	}
	_, err = holders.RegisterOfficer(t.Context(), req)
	require.NoError(t, err)
}

func barrierOf(t *testing.T, r *protection.Reporter) protection.BarrierProtection {
	t.Helper()
	got, err := r.TenantStore(t.Context(), acme)
	require.NoError(t, err)
	return got.Barrier
}

// aead is what a report states of a barrier cipher; which one a barrier uses
// depends on the machine.
func aead(id seal.SymmetricAlgorithm, limit int64) protection.Algorithm {
	return protection.Algorithm{
		Name: id.String(), Class: "none", KeyLength: 32, NonceLength: 12, TagLength: 16, MessageLimit: limit,
	}
}

var (
	dataKeyDerivation = protection.Algorithm{Name: "HKDF-SHA-256", Class: "none", KeyLength: 32, SaltLength: 32}
	keyWrap           = protection.Algorithm{Name: "AES-256-GCM", Class: "none", KeyLength: 32, NonceLength: 12, TagLength: 16}
)

// requireCipher requires got to state the cipher b's sealed root key was
// written for, and the derivation of its key with the salt's length.
func requireCipher(t *testing.T, b *seal.StorageBarrier, got protection.BarrierProtection) {
	t.Helper()
	record := b.EpochBarrier().SealedRootKeyData()
	require.NotNil(t, record)
	want := aead(record.Algorithm, 1<<32)
	require.Equal(t, &want, got.Cipher)
	require.Equal(t, &dataKeyDerivation, got.KeyDerivation)
}

func requireNoAlgorithms(t *testing.T, got protection.BarrierProtection) {
	t.Helper()
	require.Nil(t, got.Cipher)
	require.Nil(t, got.KeyDerivation)
	require.Empty(t, got.SealAlgorithms)
}

// TestReporter_Cipher_NamedWithParametersAndClass: a report names the cipher
// of the barrier it describes, the derivation of its key, and what seals the
// root key, each with its parameters and class, read from the live barrier.
// The FIPS mode refuses Argon2id, so there the passphrase barriers use PBKDF2.
func TestReporter_Cipher_NamedWithParametersAndClass(t *testing.T) {
	creds := func(t *testing.T) seal.Credentials {
		return seal.MustCredentials(t.Context(), []byte(passphrase))
	}
	software := func(t *testing.T, version seal.KDFVersion, params seal.KDFParams) seal.SealingStrategy {
		t.Helper()
		strategy, err := quicraftseal.NewDeferredSoftwareStrategyWithParams(version, params)
		require.NoError(t, err)
		return strategy
	}
	argon, pbkdf2 := quicraftseal.DefaultKDFParams(), quicraftseal.DefaultFIPSKDFParams()
	argonDerivation := protection.Algorithm{
		Name: "Argon2id", Class: "none", KeyLength: int(argon.KeyLen),
		Iterations: int(argon.Time), MemoryKiB: argon.Memory, Threads: argon.Threads,
	}
	pbkdf2Derivation := protection.Algorithm{
		Name: "PBKDF2-SHA-256", Class: "none", KeyLength: int(pbkdf2.KeyLen),
		Iterations: pbkdf2.Iterations,
	}
	version, params, derivation := seal.KDFArgon2id, argon, argonDerivation
	if seal.FIPSEnabled() {
		version, params, derivation = seal.KDFPbkdf2SHA256, pbkdf2, pbkdf2Derivation
	}
	uncosted := []protection.Algorithm{{Name: derivation.Name, Class: "none"}, keyWrap}

	t.Run("passphrase, open, sealed and after a restart", func(t *testing.T) {
		node, store := sealtest.UnsealedBarrier(t), seal.NewMemoryBackend()
		b, r := openTenant(t, node, store, software(t, version, params))
		requireNoAlgorithms(t, barrierOf(t, r)) // no key yet
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		got := barrierOf(t, r)
		requireCipher(t, b, got)
		require.Equal(t, []protection.Algorithm{derivation, keyWrap}, got.SealAlgorithms)
		require.NoError(t, b.Seal())
		got = barrierOf(t, r)
		requireCipher(t, b, got)
		require.Equal(t, uncosted, got.SealAlgorithms, "nothing proves the costs of a sealed barrier")
		restarted, r := openTenant(t, node, store, software(t, version, params))
		got = barrierOf(t, r)
		require.Nil(t, restarted.EpochBarrier().SealedRootKeyData(), "the stored record is what the report read")
		requireCipher(t, b, got)
		require.Equal(t, uncosted, got.SealAlgorithms)

		record, err := restarted.ExportSealedBlob(t.Context())
		require.NoError(t, err)
		var sealed seal.SealedRootKey
		require.NoError(t, json.Unmarshal(record, &sealed))
		sealed.Salt = nil
		unusable, err := json.Marshal(&sealed)
		require.NoError(t, err)
		paths, err := store.List(t.Context(), "")
		require.NoError(t, err)
		for _, path := range paths {
			if stored, err := store.Get(t.Context(), path); err == nil && bytes.Equal(stored, record) {
				require.NoError(t, store.Put(t.Context(), path, unusable))
			}
		}
		stored, err := restarted.ExportSealedBlob(t.Context())
		require.NoError(t, err)
		require.Equal(t, unusable, stored)
		requireNoAlgorithms(t, barrierOf(t, r)) // no barrier opens with this record
	})
	t.Run("passphrase, sealed on a node set up with other costs", func(t *testing.T) {
		node, store := sealtest.UnsealedBarrier(t), seal.NewMemoryBackend()
		b, _ := openTenant(t, node, store, software(t, version, params))
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		require.NoError(t, b.Seal())

		changed := params
		changed.Time++
		changed.Iterations++
		b, r := openTenant(t, node, store, software(t, version, changed))
		require.Error(t, b.Unseal(t.Context(), creds(t)), "the costs are not those the key was wrapped with")
		require.NotNil(t, b.EpochBarrier().SealedRootKeyData())
		require.Equal(t, uncosted, barrierOf(t, r).SealAlgorithms)
	})
	t.Run("PBKDF2, and a node set up for Argon2id", func(t *testing.T) {
		node, store := sealtest.UnsealedBarrier(t), seal.NewMemoryBackend()
		b, r := openTenant(t, node, store, software(t, seal.KDFPbkdf2SHA256, pbkdf2))
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		require.Equal(t, []protection.Algorithm{pbkdf2Derivation, keyWrap}, barrierOf(t, r).SealAlgorithms)
		require.NoError(t, b.Seal())

		if seal.FIPSEnabled() {
			_, err := quicraftseal.NewDeferredSoftwareStrategyWithParams(seal.KDFArgon2id, argon)
			require.ErrorIs(t, err, quicraftseal.ErrKDFNotFIPSApproved, "no node is set up for Argon2id in this mode")
			return
		}
		b, r = openTenant(t, node, store, software(t, seal.KDFArgon2id, argon))
		require.NoError(t, b.Unseal(t.Context(), creds(t)))
		require.Equal(t, []protection.Algorithm{{Name: "PBKDF2-SHA-256", Class: "none"}, keyWrap},
			barrierOf(t, r).SealAlgorithms, "the costs are not known here")
	})
	t.Run("Shamir", func(t *testing.T) {
		strategy, err := seal.NewShamirStrategy(2, 3)
		require.NoError(t, err)
		b, r := openTenant(t, sealtest.UnsealedBarrier(t), seal.NewMemoryBackend(), strategy)
		sealtest.NewCustody("alice", "bob", "carol").Install(b)
		_, err = b.InitializeShamir(t.Context(), "")
		require.NoError(t, err)
		got := barrierOf(t, r)
		requireCipher(t, b, got)
		require.Equal(t, []protection.Algorithm{
			{Name: "Shamir", Class: "none", Threshold: 2, Shares: 3}, keyWrap,
		}, got.SealAlgorithms)
	})
	t.Run("Shamir, split 2 of 3, on a node set up for 3 of 5", func(t *testing.T) {
		shamir := func(threshold, total int) seal.SealingStrategy {
			strategy, err := seal.NewShamirStrategy(threshold, total)
			require.NoError(t, err)
			return strategy
		}
		node, store := sealtest.UnsealedBarrier(t), seal.NewMemoryBackend()
		custody := sealtest.NewCustody("alice", "bob", "carol")
		b, _ := openTenant(t, node, store, shamir(2, 3))
		custody.Install(b)
		_, err := b.InitializeShamir(t.Context(), "")
		require.NoError(t, err)
		require.NoError(t, b.Seal())

		b, r := openTenantSplit(t, node, store, shamir(3, 5), 3, 5)
		custody.Install(b)
		want := []protection.Algorithm{{Name: "Shamir", Class: "none", Threshold: 2, Shares: 3}, keyWrap}
		require.Nil(t, b.EpochBarrier().SealedRootKeyData())
		require.Equal(t, want, barrierOf(t, r).SealAlgorithms, "the stored record and roster, before any unseal")
		_, err = custody.Quorum(t.Context(), b, seal.DomainUnseal, seal.OpUnseal, "alice", "bob")
		require.NoError(t, err)
		require.False(t, b.IsSealed())
		require.Equal(t, want, barrierOf(t, r).SealAlgorithms)
		require.NoError(t, b.Seal())
		require.Equal(t, want, barrierOf(t, r).SealAlgorithms, "sealed")

		paths, err := store.List(t.Context(), "")
		require.NoError(t, err)
		rosters := 0
		for _, path := range paths {
			if strings.HasSuffix(path, seal.WrappedRootKeyPath(tenantRootKeyPath)) {
				rosters++
				require.NoError(t, store.Delete(t.Context(), path))
			}
		}
		require.Equal(t, 1, rosters)
		require.Equal(t, []protection.Algorithm{{Name: "Shamir", Class: "none"}, keyWrap},
			barrierOf(t, r).SealAlgorithms, "no roster says how the key was split")
	})
	suite := func(name, class string) protection.Algorithm {
		return protection.Algorithm{Name: name, Class: keydelivery.AlgorithmClass(class)}
	}
	classical := suite("DHKEM-P-256/HKDF-SHA-256/AES-256-GCM", "classical")
	hybrid := suite("DHKEM-P-256+ML-KEM-768/HKDF-SHA-256/AES-256-GCM", "hybrid")
	split := protection.Algorithm{Name: "Shamir", Class: "none", Threshold: 2, Shares: 3}
	for _, tc := range []struct {
		name string
		kems [3]string // empty: the holder's P-256 certificate key
		want []protection.Algorithm
	}{
		{"classical", [3]string{}, []protection.Algorithm{classical, split, keyWrap}},
		{"hybrid", [3]string{hybrid.Name, hybrid.Name, hybrid.Name}, []protection.Algorithm{hybrid, split, keyWrap}},
		{"classical and hybrid", [3]string{"", hybrid.Name, ""}, []protection.Algorithm{hybrid, classical, split, keyWrap}},
	} {
		t.Run("Shamir, shares in envelopes, "+tc.name, func(t *testing.T) {
			strategy, err := seal.NewShamirStrategy(2, 3)
			require.NoError(t, err)
			b, r := openTenant(t, sealtest.UnsealedBarrier(t), seal.NewMemoryBackend(), strategy)
			ca, _ := ceremonytest.NewCA(t, "holders")
			holders, err := ceremony.NewTenantCeremonyService(acme, b, ceremony.HolderDeps{CA: ca, TrustDomain: "example.com"}, slog.New(slog.DiscardHandler))
			require.NoError(t, err)
			b.SetCeremonyDistributor(holders)
			b.SetHolderVerifier(holders)
			for i, name := range []string{"alice", "bob", "carol"} {
				enrolHolder(t, holders, name, tc.kems[i])
			}
			_, err = holders.InitializeShamir(t.Context(), b, "")
			require.NoError(t, err)
			require.Equal(t, tc.want, barrierOf(t, r).SealAlgorithms)

			enrolHolder(t, holders, "dave", keydelivery.KEMP384)
			require.Equal(t, tc.want, barrierOf(t, r).SealAlgorithms, "dave has no share of this distribution")

			require.NoError(t, b.Seal())
			require.Equal(t, []protection.Algorithm{split, keyWrap}, barrierOf(t, r).SealAlgorithms,
				"a sealed barrier cannot read its holders' records")
		})
	}
	t.Run("Shamir, a holder enrolled again since", func(t *testing.T) {
		strategy, err := seal.NewShamirStrategy(2, 3)
		require.NoError(t, err)
		b, r := openTenant(t, sealtest.UnsealedBarrier(t), seal.NewMemoryBackend(), strategy)
		ca, _ := ceremonytest.NewCA(t, "holders")
		holders, err := ceremony.NewTenantCeremonyService(acme, b, ceremony.HolderDeps{CA: ca, TrustDomain: "example.com"}, slog.New(slog.DiscardHandler))
		require.NoError(t, err)
		b.SetCeremonyDistributor(holders)
		b.SetHolderVerifier(holders)
		for _, name := range []string{"alice", "bob", "carol"} {
			enrolHolder(t, holders, name, "")
		}
		_, err = holders.InitializeShamir(t.Context(), b, "")
		require.NoError(t, err)

		records, err := ceremony.NewScopedOfficerRegistry(b, ceremony.ScopeTenant(acme))
		require.NoError(t, err)
		bob, err := records.Load(t.Context(), "bob")
		require.NoError(t, err)
		bob.CertThumbprint, bob.EncryptionKEM = "another certificate", hybrid.Name
		require.NoError(t, records.Save(t.Context(), bob))
		require.Equal(t, []protection.Algorithm{split, keyWrap}, barrierOf(t, r).SealAlgorithms,
			"no record says what bob's share was sealed with")
	})
	// A recovery quorum opens the barrier without what seals its root key.
	recovered := func(t *testing.T, strategy func() seal.SealingStrategy, initialize func(*seal.StorageBarrier) error) protection.BarrierProtection {
		t.Helper()
		node, store := sealtest.UnsealedBarrier(t), seal.NewMemoryBackend()
		custody := sealtest.NewCustody("alice", "bob", "carol")
		custody.Distributor.SetHolders(seal.DomainRecovery, "dave", "erin", "frank")
		b, _ := openTenant(t, node, store, strategy())
		custody.Install(b)
		require.NoError(t, initialize(b))
		_, err := b.GenerateRecoveryKeys(t.Context(), 2, "")
		require.NoError(t, err)
		require.NoError(t, b.Seal())

		b, r := openTenant(t, node, store, strategy())
		custody.Install(b)
		_, err = custody.Quorum(t.Context(), b, seal.DomainRecovery, seal.OpRecover, "dave", "erin")
		require.NoError(t, err)
		require.False(t, b.IsSealed())
		got := barrierOf(t, r)
		require.Equal(t, seal.StrategyID("recovery"), got.Strategy)
		requireCipher(t, b, got)
		return got
	}
	t.Run("passphrase, opened by a recovery quorum", func(t *testing.T) {
		got := recovered(t, func() seal.SealingStrategy { return software(t, version, params) },
			func(b *seal.StorageBarrier) error { return b.Initialize(t.Context(), creds(t)) })
		require.Equal(t, uncosted, got.SealAlgorithms, "a recovery does not prove the costs")
	})
	t.Run("Shamir, opened by a recovery quorum", func(t *testing.T) {
		got := recovered(t, func() seal.SealingStrategy {
			strategy, err := seal.NewShamirStrategy(2, 3)
			require.NoError(t, err)
			return strategy
		}, func(b *seal.StorageBarrier) error {
			_, err := b.InitializeShamir(t.Context(), "")
			return err
		})
		require.Equal(t, []protection.Algorithm{
			{Name: "Shamir", Class: "none", Threshold: 2, Shares: 3}, keyWrap,
		}, got.SealAlgorithms)
	})
	t.Run("passphrase, migrated from the system barrier", func(t *testing.T) {
		node := sealtest.UnsealedBarrier(t)
		b, r := openTenant(t, node, seal.NewMemoryBackend(), seal.NewSystemBarrierStrategy(node))
		require.NoError(t, b.Initialize(t.Context(), seal.Credentials{}))
		target, err := b.MintKeyedSibling(t.Context(), ".migrating", software(t, version, params), creds(t))
		require.NoError(t, err)
		defer func() { _ = target.Close() }()
		require.NoError(t, b.AdoptMigratedRootKey(t.Context(), target))
		got := barrierOf(t, r)
		require.Equal(t, seal.StrategyPassphrase, got.Strategy)
		require.Equal(t, uncosted, got.SealAlgorithms, "the stored record, not the one the barrier loaded")
	})
	t.Run("system barrier", func(t *testing.T) {
		node := sealtest.UnsealedBarrier(t)
		b, r := openTenant(t, node, seal.NewMemoryBackend(), seal.NewSystemBarrierStrategy(node))
		require.NoError(t, b.Initialize(t.Context(), seal.Credentials{}))
		got := barrierOf(t, r)
		requireCipher(t, b, got)
		id, limit, ok := node.CipherParameters(t.Context())
		require.True(t, ok)
		require.Equal(t, []protection.Algorithm{dataKeyDerivation, aead(id, limit)}, got.SealAlgorithms)
	})
	t.Run("system barrier of a node that encrypts nothing", func(t *testing.T) {
		node, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
			seal.BarrierConfig{RootKeyPath: tenantRootKeyPath}, seal.NewNoneStrategy())
		require.NoError(t, err)
		require.NoError(t, node.Initialize(t.Context(), seal.Credentials{}))
		b, r := openTenant(t, node, seal.NewMemoryBackend(), seal.NewSystemBarrierStrategy(node))
		require.NoError(t, b.Initialize(t.Context(), seal.Credentials{}))
		require.Empty(t, barrierOf(t, r).SealAlgorithms)
	})
	t.Run("none", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Barriers = f.registry
		requireNoAlgorithms(t, f.report(f.createKeyed(t, seal.StrategyNone, nil, ""), t))
	})
	t.Run("a key service, whose algorithms are its own", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Barriers = f.registry
		got := f.report(f.createKeyed(t, kmsStrategy, nil, kmsKeyRef), t)
		require.NotNil(t, got.Cipher)
		require.Equal(t, &dataKeyDerivation, got.KeyDerivation)
		require.Empty(t, got.SealAlgorithms)
	})
	t.Run("the node barrier, for a tenant without its own", func(t *testing.T) {
		f := newFixture(t)
		f.reporter.Barriers = f.registry
		got := f.report(f.create(t, tenant.IsolationPrefix), t)
		id, limit, ok := f.node.CipherParameters(t.Context())
		require.True(t, ok)
		want := aead(id, limit)
		require.Equal(t, &want, got.Cipher)
		require.Equal(t, &dataKeyDerivation, got.KeyDerivation)
		require.Len(t, got.SealAlgorithms, 2)
		require.Equal(t, keyWrap, got.SealAlgorithms[1])
	})
	t.Run("no barrier here, another strategy, a failed lookup", func(t *testing.T) {
		b, r := openTenant(t, sealtest.UnsealedBarrier(t), seal.NewMemoryBackend(), software(t, version, params))
		require.NoError(t, b.Initialize(t.Context(), creds(t)))
		live := r.Tenants.(liveTenants)
		live.strategy = kmsStrategy
		r.Tenants = live
		requireNoAlgorithms(t, barrierOf(t, r)) // the strategy changed under the read

		registry := live.registry
		r.Barriers = failingBarriers{registry, seal.ErrTenantNotFound}
		requireNoAlgorithms(t, barrierOf(t, r))

		failed := errors.New("lookup failed")
		r.Barriers = failingBarriers{registry, failed}
		_, err := r.TenantStore(t.Context(), acme)
		require.ErrorIs(t, err, failed)

		live.strategy = ""
		r.Tenants, r.Barriers = live, registry
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = r.TenantStore(ended, acme)
		require.ErrorIs(t, err, context.Canceled, "what was not read is not reported as unknown")

		ending, cancel := context.WithCancel(t.Context())
		defer cancel()
		r.Barriers = endingBarriers{failingBarriers{registry, seal.ErrTenantNotFound}, cancel}
		live.strategy = kmsStrategy // needs no lookup of its own
		r.Tenants = live
		got, err := r.TenantStore(ending, acme)
		require.ErrorIs(t, err, context.Canceled, "the context ended while a missing barrier was looked up")
		require.Nil(t, got)
	})
}
