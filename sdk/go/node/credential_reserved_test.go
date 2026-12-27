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

//go:build !integration

package node

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestWithReservedCredentialPrefixes_EmptyAndOwnRefused(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prefixes []string
	}{
		{"empty", []string{""}},
		{"blank", []string{" \t"}},
		{"an empty one after a good one", []string{"app/", ""}},
		{"own records", []string{"__sys:"}},
		{"inside own records", []string{"__sys:credentials/"}},
		{"covers own records", []string{"__"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			opt := WithReservedCredentialPrefixes(tc.prefixes...)
			standalone, standaloneErr := NewStandaloneNode(ctx, sealedStandaloneConfig(t, t.TempDir()), nil,
				WithSealPassphrase([]byte(nodeSealPass)), opt)
			clustered, clusteredErr := NewClusteredNode(ctx, newRaftIsolationConfig(t), raftMembers(), nil, opt)
			for boot, got := range map[string]struct {
				n   *Node
				err error
			}{"standalone": {standalone, standaloneErr}, "clustered": {clustered, clusteredErr}} {
				var refused *ConfigError
				if got.n != nil || !errors.As(got.err, &refused) || refused.Field != "WithReservedCredentialPrefixes" {
					t.Errorf("%s node = %v, err = %v; want no node and a *ConfigError for the option", boot, got.n, got.err)
				}
				if got.n != nil {
					_ = got.n.Close()
				}
			}
		})
	}
}

// readReserved reads name through the handle.
func readReserved(t *testing.T, h *ReservedCredentials, name string) (string, error) {
	t.Helper()
	buf, err := h.Retrieve(context.Background(), name)
	if err != nil {
		return "", err
	}
	defer buf.Destroy()
	value, err := secure.CopyOut(buf)
	require.NoError(t, err)
	return string(value), nil
}

// TestReservedCredentialNames_HandleReadsAndWrites drives the handle through
// store, read, rotate and delete, across restarts of a standalone and a raft
// node, while the node's own credential service refuses the same name.
func TestReservedCredentialNames_HandleReadsAndWrites(t *testing.T) {
	standalone := sealedStandaloneConfig(t, t.TempDir())
	clustered := newRaftIsolationConfig(t)
	clustered.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test
	for _, tc := range []struct {
		name string
		boot func(opts []server.ServerOption) (*Node, error)
	}{
		{"standalone", func(opts []server.ServerOption) (*Node, error) {
			return NewStandaloneNode(context.Background(), standalone, opts,
				WithSealPassphrase([]byte(nodeSealPass)), WithReservedCredentialPrefixes("app/"))
		}},
		{"raft", func(opts []server.ServerOption) (*Node, error) {
			return NewClusteredNode(context.Background(), clustered, raftMembers(), opts,
				WithReservedCredentialPrefixes("app/"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			trail := audit.NewRingBuffer(256)
			boot := func() (*Node, *ReservedCredentials) {
				n, err := tc.boot([]server.ServerOption{server.WithAuditLogger(trail)})
				require.NoError(t, err)
				t.Cleanup(func() { _ = n.Close() })
				h, err := n.ReservedCredentials("app/")
				require.NoError(t, err)
				return n, h
			}

			n, h := boot()
			require.NoError(t, h.Store(ctx, "app/key", []byte("v1")))
			got, err := readReserved(t, h, "app/key")
			require.NoError(t, err)
			require.Equal(t, "v1", got)
			_, err = n.Services().Credential.CredentialRetrieveBuffer(ctx, "app/key")
			require.ErrorIs(t, err, credentials.ErrReservedCredentialName)

			require.NoError(t, n.Close())
			require.ErrorIs(t, h.Store(ctx, "app/key", []byte("late")), credentials.ErrStoreUnavailable)

			n, h = boot()
			got, err = readReserved(t, h, "app/key")
			require.NoError(t, err, "read after a restart")
			require.Equal(t, "v1", got)
			res, err := h.Rotate(ctx, "app/key", credentials.RotateOptions{NewValue: []byte("v2"), GracePeriod: time.Hour})
			require.NoError(t, err)
			require.Equal(t, "app/key", res.Name)
			require.Equal(t, res.PreviousVersion+1, res.NewVersion)
			require.NoError(t, n.Close())

			_, h = boot()
			got, err = readReserved(t, h, "app/key")
			require.NoError(t, err)
			require.Equal(t, "v2", got, "the rotated value after a restart")
			require.NoError(t, h.Delete(ctx, "app/key"))
			_, err = readReserved(t, h, "app/key")
			require.ErrorIs(t, err, credentials.ErrCredentialNotFound)

			seen := map[string]bool{}
			for _, ev := range trail.Snapshot() {
				if ev.Resource == "credential:app/key" {
					seen[ev.Action+" "+ev.Outcome] = true
					require.Equal(t, tenantid.System, ev.TenantID, "%s is recorded for the system tenant", ev.Action)
				}
			}
			for _, want := range []string{"store success", "retrieve success", "retrieve failure", "rotate success", "delete success"} {
				require.True(t, seen[want], "trail = %v, want %q", seen, want)
			}
		})
	}
}

// TestReservedCredentials_HandleStaysInItsPrefixAndStore: a handle exists
// for a configured prefix only, reaches no name outside it, and acts on the
// system store whatever tenant and identity its context carries.
func TestReservedCredentials_HandleStaysInItsPrefixAndStore(t *testing.T) {
	ctx := context.Background()
	trail := audit.NewRingBuffer(256)
	n, err := NewStandaloneNode(ctx, sealedStandaloneConfig(t, t.TempDir()),
		[]server.ServerOption{server.WithAuditLogger(trail)}, WithSealPassphrase([]byte(nodeSealPass)),
		WithReservedCredentialPrefixes("app/"), WithReservedCredentialPrefixes("host/"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	var refused *ConfigError
	for _, prefix := range []string{"", "ap", "app", "app/key", "other/"} {
		if h, err := n.ReservedCredentials(prefix); h != nil || !errors.As(err, &refused) {
			t.Errorf("ReservedCredentials(%q) = %v, %v; want a *ConfigError", prefix, h, err)
		}
	}
	_, err = n.ReservedCredentials("host/")
	require.NoError(t, err, "the option adds to an earlier use")

	h, err := n.ReservedCredentials("app/")
	require.NoError(t, err)
	for _, name := range []string{"", "db", "host/key"} {
		_, retrieveErr := h.Retrieve(ctx, name)
		_, rotateErr := h.Rotate(ctx, name, credentials.RotateOptions{NewValue: []byte("v")})
		for verb, err := range map[string]error{
			"Store": h.Store(ctx, name, []byte("v")), "Retrieve": retrieveErr, "Rotate": rotateErr, "Delete": h.Delete(ctx, name),
		} {
			if !errors.As(err, &refused) {
				t.Errorf("%s(%q) = %v, want a *ConfigError", verb, name, err)
			}
		}
	}

	acme := auth.WithIdentity(tenant.WithTenantID(ctx, "acme"), &auth.Identity{Subject: "host", TenantID: "acme"})
	require.NoError(t, h.Store(acme, "app/key", []byte("v")))
	buf, err := h.Retrieve(acme, "app/key")
	require.NoError(t, err)
	buf.Destroy()
	got, err := readReserved(t, h, "app/key")
	require.NoError(t, err)
	require.Equal(t, "v", got)
	for _, action := range []string{"store", "retrieve"} {
		recorded := slices.ContainsFunc(trail.Snapshot(), func(ev audit.AuditEvent) bool {
			return ev.Action == action && ev.Resource == "credential:app/key" && ev.Actor == "host" && ev.TenantID == tenantid.System
		})
		require.True(t, recorded, "the %s is on the system tenant's trail under its actor", action)
	}
}
