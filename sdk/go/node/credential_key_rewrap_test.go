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

package node

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// namedKeyWrapper gives a software wrapper another name, as a wrapper over
// another device has.
type namedKeyWrapper struct {
	credentials.KeyWrapper
	name string
}

func (w namedKeyWrapper) Name() string { return w.name }

func testKeyWrapper(t *testing.T, name string, seed byte) credentials.KeyWrapper {
	t.Helper()
	w, err := credentials.NewSoftwareKeyWrapper(bytes.Repeat([]byte{seed}, 32))
	require.NoError(t, err)
	return namedKeyWrapper{KeyWrapper: w, name: name}
}

// requireRewrapAcrossRestart stores a credential under one wrapper, rewraps
// it there, restarts the node under another wrapper with the first named as
// the previous one, and reads the credential back.
func requireRewrapAcrossRestart(t *testing.T, replica uint64, boot func(...NodeOption) (*Node, error)) {
	t.Helper()
	ctx := context.Background()
	first, second := testKeyWrapper(t, "hsm-a", 1), testKeyWrapper(t, "hsm-b", 2)

	n, err := boot(WithCredentialKeyWrapper(first))
	require.NoError(t, err)
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = n.Close()
		}
	})
	// A node with a wrapper refuses the write until the cluster seals values.
	require.Eventually(t, func() bool {
		err := n.Services().Credential.CredentialStore(ctx, "db", []byte("value"))
		if err != nil && !errors.Is(err, credentials.ErrLifecycleInactive) {
			t.Errorf("store: %v", err)
		}
		return err == nil
	}, 60*time.Second, 50*time.Millisecond)

	keys, err := service.CredentialKeys(n.Services().Credential)
	require.NoError(t, err)
	before, err := keys.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Equal(t, "hsm-a", before[0].Wrapper)
	require.Equal(t, replica, before[0].ReplicaID)
	require.NoError(t, keys.RewrapCredentialKey(ctx))
	after, err := keys.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	require.Len(t, after, 1)
	require.True(t, after[0].CreatedAt.After(before[0].CreatedAt), "the data key was not wrapped again")
	require.NoError(t, n.Close())
	closed = true

	m, err := boot(WithCredentialKeyWrapper(second), WithPreviousCredentialKeyWrapper(first))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	keys, err = service.CredentialKeys(m.Services().Credential)
	require.NoError(t, err)
	st, err := keys.CredentialKeyStatus(ctx)
	require.NoError(t, err)
	require.Len(t, st, 1)
	require.Equal(t, "hsm-b", st[0].Wrapper, "the start did not replace the wrapping")
	buf, err := m.Services().Credential.CredentialRetrieveBuffer(ctx, "db")
	require.NoError(t, err)
	got, err := service.CredentialWireValue(buf)
	require.NoError(t, err)
	require.Equal(t, []byte("value"), got)
}

func TestNode_CredentialKeyRewrap_Standalone(t *testing.T) {
	cfg := newTenantIsolationConfig(t)
	requireRewrapAcrossRestart(t, cfg.Raft.ReplicaID, func(opts ...NodeOption) (*Node, error) {
		return NewStandaloneNode(context.Background(), cloneConfig(cfg), nil, opts...)
	})
}

func TestNode_CredentialKeyRewrap_OneMemberRaft(t *testing.T) {
	cfg := newRaftIsolationConfig(t)
	requireRewrapAcrossRestart(t, cfg.Raft.ReplicaID, func(opts ...NodeOption) (*Node, error) {
		return NewClusteredNode(context.Background(), cloneConfig(cfg), raftMembers(), nil,
			append(opts, WithNoSyncWrites())...)
	})
}

func cloneConfig(cfg *qrdbconfig.Config) *qrdbconfig.Config {
	c := *cfg
	return &c
}
