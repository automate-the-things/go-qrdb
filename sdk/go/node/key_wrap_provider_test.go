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

package node_test

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/server"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	embedderKEK  = "embedder-kek"
	tenantKeyRef = "tenant-kek"
	backupKeyRef = "backup-kek"
)

// errNoSuchKEK is the cause the provider reports for a key it does not hold.
var errNoSuchKEK = errors.New("the provider holds no such key")

// aeadKeyWrap is an embedder's own sdk.KeyWrapProvider: it holds one AES-256
// key per reference, wraps with AES-GCM bound to that reference, and counts
// the calls that succeeded for each.
type aeadKeyWrap struct {
	mu        sync.Mutex
	keys      map[string][]byte
	wrapped   map[string]int
	unwrapped map[string]int
}

var _ sdk.KeyWrapProvider = (*aeadKeyWrap)(nil)

func newAEADKeyWrap(t *testing.T, refs ...string) *aeadKeyWrap {
	t.Helper()
	p := &aeadKeyWrap{keys: map[string][]byte{}, wrapped: map[string]int{}, unwrapped: map[string]int{}}
	for _, ref := range refs {
		p.replaceKey(t, ref)
	}
	return p
}

// replaceKey puts a fresh key under ref, so nothing wrapped under the key it
// replaces unwraps any more.
func (p *aeadKeyWrap) replaceKey(t *testing.T, ref string) {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.keys[ref] = key
}

// calls returns how many keys were wrapped and unwrapped under ref.
func (p *aeadKeyWrap) calls(ref string) (wrapped, unwrapped int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.wrapped[ref], p.unwrapped[ref]
}

func (p *aeadKeyWrap) ProviderID() string { return embedderKEK }

func (p *aeadKeyWrap) Wrap(_ context.Context, keyRef string, dek []byte) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	aead, err := p.aead(keyRef)
	if err != nil {
		return nil, &sdk.KeyWrapWrapFailedError{Err: err}
	}
	p.wrapped[keyRef]++
	return aead.Seal(nil, nil, dek, []byte(keyRef)), nil
}

func (p *aeadKeyWrap) Unwrap(_ context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	aead, err := p.aead(keyRef)
	if err != nil {
		return nil, &sdk.KeyWrapUnwrapFailedError{}
	}
	dek, err := aead.Open(nil, nil, wrapped, []byte(keyRef))
	if err != nil {
		return nil, &sdk.KeyWrapUnwrapFailedError{}
	}
	p.unwrapped[keyRef]++
	return dek, nil
}

func (p *aeadKeyWrap) aead(keyRef string) (cipher.AEAD, error) {
	key, ok := p.keys[keyRef]
	if !ok {
		return nil, errNoSuchKEK
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCMWithRandomNonce(block)
}

// bootKeyWrapNode boots an embedded standalone node that wraps its tenant
// data keys under tenantKeyRef of the provider serverOpt supplies.
func bootKeyWrapNode(t *testing.T, sealed bool, serverOpt server.ServerOption) *node.Node {
	t.Helper()
	return bootClientNode(t, sealed, []server.ServerOption{serverOpt},
		node.WithDEKProviderID(embedderKEK),
		node.WithDEKKeyRef(func(string) string { return tenantKeyRef }),
	)
}

// bootClientNode boots an embedded standalone node with no listener and with
// authentication off, so its client needs no caller identity: the tests that
// use it are not about who may call.
func bootClientNode(t *testing.T, sealed bool, serverOpts []server.ServerOption, opts ...node.NodeOption) *node.Node {
	t.Helper()
	cfg := sdk.DefaultDaemonConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = "memory"
	cfg.Databases = []sdk.DaemonDatabaseConfig{{Name: "default", Backend: "memory"}}
	cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
	cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
	cfg.Seal.Enabled = sealed
	cfg.Seal.Strategy = "none"
	authOn := false
	cfg.Auth.Enabled = &authOn
	n, err := node.NewStandaloneNode(context.Background(), cfg, serverOpts, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func encryptedBackup(keyRef string) *transport.BackupRequest {
	return &transport.BackupRequest{
		Destination:   "key-wrap",
		Encryption:    transport.EncryptionAES256,
		KeyProviderID: embedderKEK,
		KeyRef:        keyRef,
	}
}

// An embedder that imports nothing of pkg/ supplies its own key-wrap
// provider: the node wraps and unwraps a tenant's data key and a backup's
// data key with it, each under its own reference, with the seal on and off
// and whether the provider is passed alone or in a registry.
func TestKeyWrapProvider_WrapsATenantKeyAndABackupKey(t *testing.T) {
	alone := func(_ *testing.T, p sdk.KeyWrapProvider) server.ServerOption { return server.WithKeyWrapProvider(p) }
	registered := func(t *testing.T, p sdk.KeyWrapProvider) server.ServerOption {
		var registry sdk.KeyWrapRegistry = sdk.NewKeyWrapRegistry()
		var factory sdk.KeyWrapProviderFactory = func() (sdk.KeyWrapProvider, error) { return p, nil }
		require.NoError(t, registry.Register(p.ProviderID(), factory))
		return server.WithKeyWrapRegistry(registry)
	}
	for _, tc := range []struct {
		name   string
		sealed bool
		option func(*testing.T, sdk.KeyWrapProvider) server.ServerOption
	}{
		{"seal on, provider", true, alone},
		{"seal off, provider", false, alone},
		{"seal on, registry", true, registered},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			kek := newAEADKeyWrap(t, tenantKeyRef, backupKeyRef)
			n := bootKeyWrapNode(t, tc.sealed, tc.option(t, kek))

			dek := n.Client().DEK()
			sealed, err := dek.TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("secret"), AAD: []byte("aad")})
			require.NoError(t, err)
			wrapped, unwrapped := kek.calls(tenantKeyRef)
			require.Equal(t, 1, wrapped, "the tenant key was not wrapped by the provider")
			opened, err := dek.TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: sealed.Ciphertext, AAD: []byte("aad")})
			require.NoError(t, err)
			require.Equal(t, []byte("secret"), opened.Plaintext)
			_, afterDecrypt := kek.calls(tenantKeyRef)
			require.Greater(t, afterDecrypt, unwrapped, "the decrypt did not unwrap the tenant key with the provider")

			wrapped, _ = kek.calls(backupKeyRef)
			require.Zero(t, wrapped, "a tenant key was wrapped under the backup's reference")
			backup, err := n.Client().Backup().CreateBackup(ctx, encryptedBackup(backupKeyRef))
			require.NoError(t, err)
			wrapped, unwrapped = kek.calls(backupKeyRef)
			require.Equal(t, 1, wrapped, "the backup key was not wrapped by the provider")
			require.Zero(t, unwrapped)
			// The verify authenticates the backup's manifest with the key the
			// provider unwrapped. A standalone node that serves refuses a full
			// restore before it unwraps any key.
			verified, err := n.Client().Backup().VerifyBackup(ctx, backup.ID)
			require.NoError(t, err)
			require.True(t, verified.Valid, "%v", verified.Errors)
			_, unwrapped = kek.calls(backupKeyRef)
			require.Equal(t, 1, unwrapped, "the backup key was not unwrapped by the provider")
		})
	}
}

// The failures of the provider, and those of the registry it is resolved
// through, reach an embedder that imports nothing of pkg/ as the errors sdk
// names.
func TestKeyWrapProvider_FailuresKeepTheirNames(t *testing.T) {
	ctx := context.Background()

	t.Run("wrap", func(t *testing.T) {
		n := bootKeyWrapNode(t, true, server.WithKeyWrapProvider(newAEADKeyWrap(t)))

		_, err := n.Client().DEK().TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("secret")})
		var failed *sdk.KeyWrapWrapFailedError
		require.ErrorAs(t, err, &failed)
		require.ErrorIs(t, failed, errNoSuchKEK)

		_, err = n.Client().Backup().CreateBackup(ctx, encryptedBackup(backupKeyRef))
		failed = nil
		require.ErrorAs(t, err, &failed)
		require.ErrorIs(t, failed, errNoSuchKEK)
	})

	t.Run("unwrap", func(t *testing.T) {
		kek := newAEADKeyWrap(t, tenantKeyRef, backupKeyRef)
		n := bootKeyWrapNode(t, true, server.WithKeyWrapProvider(kek))
		sealed, err := n.Client().DEK().TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("secret")})
		require.NoError(t, err)
		backup, err := n.Client().Backup().CreateBackup(ctx, encryptedBackup(backupKeyRef))
		require.NoError(t, err)

		kek.replaceKey(t, tenantKeyRef)
		kek.replaceKey(t, backupKeyRef)

		_, err = n.Client().DEK().TenantDEKDecrypt(ctx, &transport.TenantDEKDecryptRequest{Ciphertext: sealed.Ciphertext})
		var failed *sdk.KeyWrapUnwrapFailedError
		require.ErrorAs(t, err, &failed)

		// A verify reports why a backup is not intact as text, not as an error.
		verified, err := n.Client().Backup().VerifyBackup(ctx, backup.ID)
		require.NoError(t, err)
		require.False(t, verified.Valid)
		require.Len(t, verified.Errors, 1)
		require.Contains(t, verified.Errors[0], (&sdk.KeyWrapUnwrapFailedError{}).Error())
	})

	t.Run("provider closed", func(t *testing.T) {
		n := bootKeyWrapNode(t, true, server.WithKeyWrapProvider(closedKeyWrap{}))
		_, err := n.Client().DEK().TenantDEKEncrypt(ctx, &transport.TenantDEKEncryptRequest{Plaintext: []byte("secret")})
		var closed *sdk.KeyWrapProviderClosedError
		require.ErrorAs(t, err, &closed)
		require.Equal(t, embedderKEK, closed.ProviderID)
	})

	t.Run("provider not registered", func(t *testing.T) {
		n := bootKeyWrapNode(t, true, server.WithKeyWrapRegistry(sdk.NewKeyWrapRegistry()))
		_, err := n.Client().Backup().CreateBackup(ctx, encryptedBackup(backupKeyRef))
		var absent *sdk.KeyWrapProviderNotRegisteredError
		require.ErrorAs(t, err, &absent)
		require.Equal(t, embedderKEK, absent.ID)
	})

	t.Run("registration", func(t *testing.T) {
		registry := sdk.NewKeyWrapRegistry()
		factory := func() (sdk.KeyWrapProvider, error) { return closedKeyWrap{}, nil }
		require.NoError(t, registry.Register(embedderKEK, factory))
		var taken *sdk.KeyWrapProviderAlreadyRegisteredError
		require.ErrorAs(t, registry.Register(embedderKEK, factory), &taken)
		require.Equal(t, embedderKEK, taken.ID)
		var malformed *sdk.KeyWrapProviderRegisterError
		require.ErrorAs(t, registry.Register("", factory), &malformed)
	})
}

// closedKeyWrap is a provider its embedder has already closed.
type closedKeyWrap struct{}

func (closedKeyWrap) ProviderID() string { return embedderKEK }

func (closedKeyWrap) Wrap(context.Context, string, []byte) ([]byte, error) {
	return nil, &sdk.KeyWrapProviderClosedError{ProviderID: embedderKEK}
}

func (closedKeyWrap) Unwrap(context.Context, string, []byte) ([]byte, error) {
	return nil, &sdk.KeyWrapProviderClosedError{ProviderID: embedderKEK}
}
