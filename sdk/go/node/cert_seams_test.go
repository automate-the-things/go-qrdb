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
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/clienttrust"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// composerCertProvider is an embedder's own login CA.
type composerCertProvider struct{}

var _ cert.CertProvider = composerCertProvider{}

func (composerCertProvider) IssueClientCert(context.Context, *cert.IssueRequest) (*cert.IssuedCert, error) {
	return nil, errors.New("composerCertProvider: not used")
}

func (composerCertProvider) RevokeCert(context.Context, string) (*cert.RevokeResult, error) {
	return nil, errors.New("composerCertProvider: not used")
}

func (composerCertProvider) IsRevoked(context.Context, string) (bool, error) { return false, nil }

func (composerCertProvider) TenantForSerial(context.Context, string) (string, bool, error) {
	return "", false, nil
}

func (composerCertProvider) ListCerts(_ context.Context, tenantID string) ([]*cert.CertRecord, error) {
	return []*cert.CertRecord{{TenantID: tenantID, Username: "composer"}}, nil
}

// countingKeyFactory is a Key B factory that backs no tenant and counts how
// often the login CA enumerates it.
type countingKeyFactory struct{ enumerated atomic.Int32 }

var _ cakey.ProviderFactory = (*countingKeyFactory)(nil)

func (*countingKeyFactory) ProviderForTenant(string) (cakey.Provider, error) {
	return nil, &cakey.NotInitializedError{}
}

func (f *countingKeyFactory) TenantIDs(context.Context) ([]string, error) {
	f.enumerated.Add(1)
	return nil, nil
}

func TestWithCertProvider_ReplacesTheNodesLoginCA(t *testing.T) {
	n := newSeamNode(t, nil, WithCertProvider(composerCertProvider{}))
	require.IsType(t, composerCertProvider{}, n.Services().CertProv)
	recs, err := n.Services().CertProv.ListCerts(context.Background(), "acme")
	require.NoError(t, err)
	require.Len(t, recs, 1)
	require.Equal(t, "composer", recs[0].Username)
}

func TestWithCertKeyProviderFactory_ReachesTheBuiltInLoginCA(t *testing.T) {
	f := &countingKeyFactory{}
	n := newSeamNode(t, nil, WithCertKeyProviderFactory(f))
	src, ok := n.Services().CertProv.(clienttrust.CertSource)
	require.True(t, ok, "the built-in login CA is a CertSource")
	_, err := src.CACertPEMs(context.Background())
	require.NoError(t, err)
	require.Positive(t, f.enumerated.Load(), "the login CA never enumerated the composer's factory")
}

func TestMergeSeamOptions_UnsetCertProviderLeavesTheBuiltInOnTheServer(t *testing.T) {
	n := newSeamNode(t, nil)
	builtIn := n.Services().CertProv
	require.IsType(t, &cert.DefaultCertProvider{}, builtIn)

	// The merged seams reach buildServerOpts as caller options, which win;
	// an unset cert seam must not take the built-in login CA off the server.
	opts := buildServerOpts(n.Services(), nil, nil, mergeSeamOptions(nodeOptions{}, nil), true)
	require.Same(t, builtIn, server.ResolveCryptoOptions(opts...).CertProvider)
}

func TestMergeSeamOptions_SetCertProviderReachesTheServer(t *testing.T) {
	n := newSeamNode(t, nil, WithCertProvider(composerCertProvider{}))
	o := &nodeOptions{}
	WithCertProvider(composerCertProvider{})(o)

	opts := buildServerOpts(n.Services(), nil, nil, mergeSeamOptions(*o, nil), true)
	require.Equal(t, composerCertProvider{}, server.ResolveCryptoOptions(opts...).CertProvider)
}
