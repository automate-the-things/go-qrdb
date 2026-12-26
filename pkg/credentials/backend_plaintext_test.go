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

package credentials_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials/credtest"
)

const fakePlaintextName = "fake-plaintext"

var fakePlaintextDescriptor = credentials.BackendDescriptor{
	Name:     fakePlaintextName,
	Provider: "fake-cloud",
	Custody:  credentials.CustodyProviderPlaintext,
}

// fakePlaintext is a fake remote backend whose provider reads the values
// it keeps: custody class provider-plaintext.
type fakePlaintext struct{ fakeRemote }

func (*fakePlaintext) Descriptor() credentials.BackendDescriptor { return fakePlaintextDescriptor }

func init() {
	if err := credentials.RegisterBackend(fakePlaintextName, func(options map[string]string) (credentials.Backend, error) {
		b, err := newFakeRemote(options)
		if err != nil {
			return nil, err
		}
		return &fakePlaintext{fakeRemote: *b.(*fakeRemote)}, nil
	}); err != nil {
		panic(err)
	}
}

// TestConformance_FakePlaintext runs the exported conformance suite on a
// provider-plaintext fake: versions, rotation and the claim behave as on
// every backend, and a release-on-evidence credential is refused.
func TestConformance_FakePlaintext(t *testing.T) {
	deployment, _ := newFakeDeployment(t)
	credtest.Run(t, credtest.Target{
		Backend: fakePlaintextDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			var nodes []*credentials.CredentialService
			for range 2 {
				svc, err := credentials.NewCredentialService(&credentials.Config{
					Strategy:       credentials.StrategyBarrier,
					Backend:        fakePlaintextName,
					BackendOptions: map[string]string{"deployment": deployment},
				}, newMemoryStore(t), slog.New(slog.DiscardHandler), credentials.WithRotationValueSource(source), credentials.WithTenant(tenant))
				require.NoError(t, err)
				nodes = append(nodes, svc)
			}
			return nodes
		},
	})
}
