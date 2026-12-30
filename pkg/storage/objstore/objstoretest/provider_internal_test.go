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

package objstoretest

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"

	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// fatalRecorder is a testing.TB whose Fatalf records the failure instead of
// ending the goroutine, so the refusal path of NewProvider is observable.
type fatalRecorder struct {
	testing.TB
	fatal string
}

func (r *fatalRecorder) Helper() {}

func (r *fatalRecorder) Fatalf(format string, args ...any) {
	r.fatal = fmt.Sprintf(format, args...)
}

func TestNewProvider_FailsTheTestWhenTheSeamRefusesTheName(t *testing.T) {
	first := NewProvider(t)
	// Rewinding the sequence makes the next name one the factory already
	// serves, which the seam refuses.
	seq.Add(^uint64(0))
	rec := &fatalRecorder{TB: t}
	again := NewProvider(rec)
	assert.Equal(t, first.Name(), again.Name())
	assert.Contains(t, rec.fatal, first.Name())
	assert.Contains(t, rec.fatal, "already registered")
}

func TestProvider_OpenFailsOnADestroyedCredential(t *testing.T) {
	path := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(path, []byte("fake-secret-access-key"), 0o600))
	h, err := secure.ReadFileHandle(path)
	require.NoError(t, err)
	require.NoError(t, h.Destroy())

	p := &Provider{name: "unregistered"}
	store, err := p.open(map[string]string{}, objcommon.Credentials{Secret: h})
	require.Error(t, err)
	assert.Nil(t, store)
	assert.Empty(t, p.Deliveries(), "a credential that cannot be read is not recorded as delivered")
}
