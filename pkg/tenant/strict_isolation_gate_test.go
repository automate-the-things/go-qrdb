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

package tenant

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// strictIsolationService is a tenant service carrying check as its
// strict-isolation activation check.
type strictIsolationService struct{ check func() error }

func (s strictIsolationService) StrictIsolationCheck() func() error { return s.check }

// TestRequireStrictIsolation_FailsClosed pins that a service without the
// check, or with none injected, is refused as not active, and that an
// injected check decides otherwise.
func TestRequireStrictIsolation_FailsClosed(t *testing.T) {
	for name, svc := range map[string]any{"no gate": struct{}{}, "nil service": nil, "nil check": strictIsolationService{}} {
		var notActive *feature.NotActiveError
		if err := RequireStrictIsolation(svc); !errors.As(err, &notActive) || notActive.Feature != featuregate.StrictIsolation {
			t.Fatalf("%s: RequireStrictIsolation = %v, want NotActiveError(%s)", name, err, featuregate.StrictIsolation)
		}
	}
	refused := errors.New("not yet")
	assert.ErrorIs(t, RequireStrictIsolation(strictIsolationService{check: func() error { return refused }}), refused)
	assert.NoError(t, RequireStrictIsolation(strictIsolationService{check: func() error { return nil }}))
}

// TestStrictIsolationFeature_MatchesFeatureGate pins the plain value
// pkg/tenant refuses with to the cluster feature gate's name.
func TestStrictIsolationFeature_MatchesFeatureGate(t *testing.T) {
	if strictIsolationFeature != featuregate.StrictIsolation {
		t.Fatalf("strictIsolationFeature = %q, want %q", strictIsolationFeature, featuregate.StrictIsolation)
	}
}
