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
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

const (
	fastPool  = "fast"
	aesXTS    = "AES-256-XTS"
	luksName  = "test-luks"
	deviceKey = seal.StrategyID("test-device")
)

// The node's catalog is what a Reporter reads pools from.
var _ = protection.Reporter{VolumePools: (*volume.Catalog)(nil)}

// pools is a catalog of volume pools: pool name to provider name.
type pools map[string]string

func (p pools) GetPool(_ context.Context, name string) (*volume.PoolDetail, error) {
	provider, ok := p[name]
	if !ok {
		return nil, &volume.PoolNotFoundError{Pool: name}
	}
	return &volume.PoolDetail{PoolView: volume.PoolView{Pool: volume.Pool{Name: name, Provider: provider}}}, nil
}

// silentProvider is a provider that does not say whether its volumes can be
// locked.
type silentProvider struct{}

func (silentProvider) Name() string { return luksName }

func (silentProvider) Open(context.Context, volume.Spec) (volume.Volume, error) {
	return nil, errors.New("a report opened a volume")
}

// lockableProvider is an encrypting provider that names no cipher.
type lockableProvider struct{ silentProvider }

func (lockableProvider) OpensLockable() bool { return true }

// cipherProvider is an encrypting provider that names each pool's cipher.
type cipherProvider struct {
	lockableProvider
	ciphers map[string]string
	err     error
}

func (p *cipherProvider) VolumeCipher(_ context.Context, pool string) (string, error) {
	return p.ciphers[pool], p.err
}

// plainCipherProvider names a cipher although its volumes cannot be locked.
type plainCipherProvider struct{ *cipherProvider }

func (plainCipherProvider) OpensLockable() bool { return false }

// custodian is an injected volume.KeyProvider. A report never asks it for a
// key.
type custodian struct{ t *testing.T }

func (c custodian) VolumeKey(context.Context, string, string, string) (volume.VolumeKey, error) {
	c.t.Error("a report asked for a volume key")
	return volume.VolumeKey{}, errors.New("refused")
}

// poolReporter is a node with one pool, opened by provider, whose volume keys
// derive from node.
func poolReporter(t *testing.T, node *seal.StorageBarrier, provider volume.Provider) *protection.Reporter {
	t.Helper()
	registry := volume.NewRegistry()
	if _, err := registry.Lookup(provider.Name()); err != nil { // "dir" is built in
		require.NoError(t, registry.Register(provider))
	}
	return &protection.Reporter{
		NodeID: nodeID, NodeBarrier: node,
		VolumePools: pools{fastPool: provider.Name()}, VolumeProviders: registry,
	}
}

// nodeBarrier is a node barrier over an empty store, not yet initialized.
func nodeBarrier(t *testing.T, strategy seal.SealingStrategy) *seal.StorageBarrier {
	t.Helper()
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "root-key", DeploymentID: 1}, strategy)
	require.NoError(t, err)
	return b
}

func poolReport(t *testing.T, r *protection.Reporter) *protection.Report {
	t.Helper()
	got, err := r.VolumePool(t.Context(), fastPool)
	require.NoError(t, err)
	require.Equal(t, protection.Subject{VolumePool: fastPool}, got.Subject)
	require.Equal(t, nodeID, got.NodeID)
	return got
}

// TestReporter_VolumePool_KeyFromTheNodeBarrier: without an injected key
// provider a volume key derives from the node barrier, so the pool's report
// states the node barrier's live strategy and custody, and what opens it.
func TestReporter_VolumePool_KeyFromTheNodeBarrier(t *testing.T) {
	t.Run("passphrase", func(t *testing.T) {
		node := sealtest.UnsealedBarrier(t)
		r := poolReporter(t, node, lockableProvider{})
		want := protection.BarrierProtection{
			Scope: "node", Strategy: seal.StrategyPassphrase, Custody: "owner", OpenedBy: "credential",
		}
		require.Equal(t, want, poolReport(t, r).Barrier)
		require.NoError(t, node.Seal())
		require.Equal(t, want, poolReport(t, r).Barrier, "a sealed barrier is reported like an open one")
	})
	t.Run("device", func(t *testing.T) {
		device, err := sealtest.NewDeviceStrategy(deviceKey)
		require.NoError(t, err)
		node := nodeBarrier(t, device)
		r := poolReporter(t, node, lockableProvider{})
		require.Equal(t, protection.BarrierProtection{Scope: "node"}, poolReport(t, r).Barrier,
			"a barrier with no key has no strategy, no custody and nothing that opens it")
		require.NoError(t, node.Initialize(t.Context(), seal.Credentials{}))
		require.Equal(t, protection.BarrierProtection{
			Scope: "node", Strategy: deviceKey, Custody: "platform", OpenedBy: "node",
		}, poolReport(t, r).Barrier)
	})
	t.Run("none", func(t *testing.T) {
		factory, err := seal.NewDefaultStrategyRegistry().LookupFactory(seal.StrategyNone)
		require.NoError(t, err)
		none, err := factory()
		require.NoError(t, err)
		node := nodeBarrier(t, none)
		require.NoError(t, node.Initialize(t.Context(), seal.Credentials{}))
		require.Equal(t, protection.BarrierProtection{
			Scope: "node", Strategy: seal.StrategyNone, Custody: "none", OpenedBy: "node",
		}, poolReport(t, poolReporter(t, node, lockableProvider{})).Barrier)
	})
}

// TestReporter_VolumePool_InjectedKeyProvider: a key an injected provider
// releases is not the node barrier's, so nothing of the node barrier is
// reported, and what the provider does not state is left empty.
func TestReporter_VolumePool_InjectedKeyProvider(t *testing.T) {
	r := poolReporter(t, sealtest.UnsealedBarrier(t), lockableProvider{})
	r.VolumeKeys = custodian{t}
	got := poolReport(t, r)
	require.Equal(t, protection.BarrierProtection{OpenedBy: "provider"}, got.Barrier)
	require.Equal(t, new(true), got.Encrypted)
}

// TestReporter_VolumePool_NotLockableIsNotEncrypted: a provider whose volumes
// cannot be locked is reported as not encrypted, with no key and no cipher; one
// that does not say is reported as unknown, never as encrypted.
func TestReporter_VolumePool_NotLockableIsNotEncrypted(t *testing.T) {
	named := &cipherProvider{ciphers: map[string]string{fastPool: aesXTS}}
	for name, tc := range map[string]struct {
		provider  volume.Provider
		encrypted *bool
	}{
		"dir":                        {volume.NewDirProvider(), new(false)},
		"not lockable, names cipher": {plainCipherProvider{named}, new(false)},
		"does not say":               {silentProvider{}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			r := poolReporter(t, sealtest.UnsealedBarrier(t), tc.provider)
			for _, keys := range []volume.KeyProvider{nil, custodian{t}} {
				r.VolumeKeys = keys
				require.Equal(t, &protection.Report{
					Subject: protection.Subject{VolumePool: fastPool}, NodeID: nodeID, Encrypted: tc.encrypted,
				}, poolReport(t, r))
			}
		})
	}
}

// TestReporter_VolumePool_CipherFromTheProvider: the cipher is the provider's
// answer at each read. A lockable provider that names none is encrypted with an
// unknown cipher, and a cipher that cannot be read is an error.
func TestReporter_VolumePool_CipherFromTheProvider(t *testing.T) {
	provider := &cipherProvider{ciphers: map[string]string{fastPool: aesXTS, "other": "other-cipher"}}
	r := poolReporter(t, sealtest.UnsealedBarrier(t), provider)
	got := poolReport(t, r)
	require.Equal(t, new(true), got.Encrypted)
	require.Equal(t, aesXTS, got.VolumeCipher)

	provider.ciphers[fastPool] = "AES-128-XTS"
	require.Equal(t, "AES-128-XTS", poolReport(t, r).VolumeCipher)

	unknown := poolReport(t, poolReporter(t, sealtest.UnsealedBarrier(t), lockableProvider{}))
	require.Equal(t, new(true), unknown.Encrypted)
	require.Empty(t, unknown.VolumeCipher)

	provider.err = errors.New("header unreadable")
	report, err := r.VolumePool(t.Context(), fastPool)
	require.ErrorIs(t, err, provider.err)
	require.Nil(t, report)
}

// TestReporter_VolumePool_NoRaftLogAndNoCredentialPart: a pool has no Raft log
// and no credential store, and its report has no such part, also as JSON.
func TestReporter_VolumePool_NoRaftLogAndNoCredentialPart(t *testing.T) {
	provider := &cipherProvider{ciphers: map[string]string{fastPool: aesXTS}}
	got := poolReport(t, poolReporter(t, sealtest.UnsealedBarrier(t), provider))
	require.Nil(t, got.RaftLog)
	require.Nil(t, got.Credentials)

	raw, err := json.Marshal(got)
	require.NoError(t, err)
	require.JSONEq(t, `{
		"subject": {"volume_pool": "fast"},
		"node_id": "node-a",
		"barrier": {"scope": "node", "strategy": "passphrase", "custody": "owner", "opened_by": "credential"},
		"encrypted": true,
		"volume_cipher": "AES-256-XTS"
	}`, string(raw))
}

// TestReporter_VolumePool_Refusals: a pool the catalog does not have, and one
// whose provider this node does not have, are errors.
func TestReporter_VolumePool_Refusals(t *testing.T) {
	r := poolReporter(t, sealtest.UnsealedBarrier(t), lockableProvider{})
	_, err := r.VolumePool(t.Context(), "absent")
	var notFound *volume.PoolNotFoundError
	require.ErrorAs(t, err, &notFound)

	r.VolumeProviders = volume.NewRegistry()
	_, err = r.VolumePool(t.Context(), fastPool)
	var notRegistered *volume.ProviderNotRegisteredError
	require.ErrorAs(t, err, &notRegistered)
}
