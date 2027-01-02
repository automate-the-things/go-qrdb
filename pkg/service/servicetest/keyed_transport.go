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

package servicetest

import (
	"context"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// keyedReason is what the provider says when it refuses. No client may see it.
const keyedReason = "pcr 7 mismatch on host-9"

// KeyedStatus is a database barrier's status as one transport answered it.
type KeyedStatus struct {
	Sealed bool
	// Outcome, Custody and AttemptedAt are the key provider's fields, empty
	// when the status carries none.
	Outcome     string
	Custody     string
	AttemptedAt time.Time
	// Raw is the answer as text, for what it must not contain.
	Raw string
}

// KeyedTransport is one transport's calls on the system tenant's databases.
type KeyedTransport struct {
	// Create makes a file-backed database in cfg.DataDir with cfg's barrier.
	Create func(ctx context.Context, cfg database.DatabaseConfig) error
	// Unseal sends secret; an empty one sends none.
	Unseal func(ctx context.Context, name, secret string) error
	Status func(ctx context.Context, name string) (KeyedStatus, error)
	// Update sends b as the database's whole barrier configuration.
	Update func(ctx context.Context, name string, b database.DatabaseBarrierConfig) error
	// Is reports whether err is the transport's form of code.
	Is func(err error, code codes.Code) bool
}

// RunKeyedDatabases holds a transport to one behaviour for a database whose
// key a key provider releases: its create, its unseal and its status. start
// serves svc over the transport under test and registers its own cleanup.
func RunKeyedDatabases(t *testing.T, start func(t *testing.T, svc service.DatabaseServicer) KeyedTransport) {
	t.Run("create", func(t *testing.T) { keyedCreate(t, start) })
	t.Run("unseal", func(t *testing.T) { keyedUnseal(t, start) })
	t.Run("status", func(t *testing.T) { keyedStatus(t, start) })
}

func keyedCreate(t *testing.T, start func(*testing.T, service.DatabaseServicer) KeyedTransport) {
	d := NewKeyedDatabases(t)
	c := start(t, d.Service)
	ctx := t.Context()
	for _, barrier := range []database.DatabaseBarrierConfig{
		{Mode: database.BarrierModeShamir, SharesRequired: 2, SharesTotal: 3},
		{Mode: string(seal.StrategyPassphrase)},
	} {
		barrier.Enabled, barrier.KeyRef = true, KeyedRef
		err := c.Create(ctx, database.DatabaseConfig{Name: "refused", Backend: database.BackendFile, DataDir: t.TempDir(), Barrier: &barrier})
		if !c.Is(err, codes.InvalidArgument) {
			t.Fatalf("create with a key reference and mode %s = %v, want InvalidArgument", barrier.Mode, err)
		}
		if _, err := d.Service.Get("refused"); err == nil {
			t.Fatalf("a create refused for mode %s left its database", barrier.Mode)
		}
	}
	if asked := d.Provider.Requests(); len(asked) != 0 {
		t.Fatalf("the provider was asked %d times for refused settings", len(asked))
	}

	keyedMake(t, c)
	asked := d.Provider.Requests()
	if len(asked) == 0 || asked[0].KeyRef != KeyedRef || asked[0].StrategyID != KeyedMode {
		t.Fatalf("requests to the provider = %+v, want one for %s under %s", asked, KeyedRef, KeyedMode)
	}
	if st := c.status(t); st.Sealed {
		t.Fatal("the created database is sealed")
	}

	same := database.DatabaseBarrierConfig{Enabled: true, Mode: KeyedMode, KeyRef: KeyedRef}
	if err := c.Update(ctx, "vault", same); err != nil {
		t.Fatalf("update that keeps the key reference: %v", err)
	}
	other := same
	other.KeyRef = "kms://another-key"
	if err := c.Update(ctx, "vault", other); err == nil {
		t.Fatal("an update changed the key reference of a barrier that holds data")
	}
}

func keyedUnseal(t *testing.T, start func(*testing.T, service.DatabaseServicer) KeyedTransport) {
	d := NewKeyedDatabases(t)
	c := start(t, d.Service)
	keyedMake(t, c)
	if err := d.Service.SealDatabase(context.Background(), "vault"); err != nil {
		t.Fatal(err)
	}

	before := len(d.Provider.Requests())
	if err := c.Unseal(t.Context(), "vault", "a key"); !c.Is(err, codes.InvalidArgument) {
		t.Fatalf("unseal with a key = %v, want InvalidArgument", err)
	}
	if !c.status(t).Sealed || len(d.Provider.Requests()) != before {
		t.Fatal("an unseal with a key opened the database or reached its provider")
	}

	d.Provider.Refuse(keyedReason)
	if err := c.Unseal(t.Context(), "vault", ""); !c.Is(err, codes.PermissionDenied) || strings.Contains(err.Error(), keyedReason) {
		t.Fatalf("unseal the provider refuses = %v, want PermissionDenied without the provider's reason", err)
	}
	d.Provider.Allow()
	if err := c.Unseal(t.Context(), "vault", ""); err != nil {
		t.Fatalf("unseal once the key is released: %v", err)
	}
	if c.status(t).Sealed {
		t.Fatal("the database stayed sealed after its key was released")
	}
}

func keyedStatus(t *testing.T, start func(*testing.T, service.DatabaseServicer) KeyedTransport) {
	d := NewKeyedDatabases(t)
	d.Provider.SetCustody(seal.CustodyOwner)
	c := start(t, d.Service)
	keyedMake(t, c)
	c.wantStatus(t, seal.BarrierKeyReleased)
	if err := d.Service.SealDatabase(context.Background(), "vault"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		fault func()
		want  seal.BarrierKeyOutcome
		code  codes.Code
	}{
		{func() { d.Provider.Refuse(keyedReason) }, seal.BarrierKeyRefused, codes.PermissionDenied},
		{d.Provider.TakeDown, seal.BarrierKeyUnavailable, codes.Unavailable},
	} {
		tc.fault()
		if err := c.Unseal(t.Context(), "vault", ""); !c.Is(err, tc.code) {
			t.Fatalf("unseal with the provider %s = %v, want %s", tc.want, err, tc.code)
		}
		if st := c.wantStatus(t, tc.want); !st.Sealed {
			t.Fatalf("the database is open with its key %s", tc.want)
		}
	}

	plain := database.DatabaseConfig{Name: "plain", Backend: database.BackendFile, DataDir: t.TempDir()}
	if _, err := d.Service.Create(plain); err != nil {
		t.Fatal(err)
	}
	if st, err := c.Status(t.Context(), "plain"); err == nil && st.Outcome != "" {
		t.Fatalf("a database without a key reference reports the outcome %q", st.Outcome)
	}
}

// keyedMake creates the database vault over the transport.
func keyedMake(t *testing.T, c KeyedTransport) {
	t.Helper()
	if err := c.Create(t.Context(), database.DatabaseConfig{
		Name: "vault", Backend: database.BackendFile, DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: KeyedMode, KeyRef: KeyedRef},
	}); err != nil {
		t.Fatalf("create with a key reference: %v", err)
	}
}

func (c KeyedTransport) status(t *testing.T) KeyedStatus {
	t.Helper()
	st, err := c.Status(t.Context(), "vault")
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	return st
}

func (c KeyedTransport) wantStatus(t *testing.T, want seal.BarrierKeyOutcome) KeyedStatus {
	t.Helper()
	st := c.status(t)
	if st.Outcome != string(want) || st.Custody != seal.CustodyOwner.String() || st.AttemptedAt.IsZero() {
		t.Fatalf("status = %+v, want outcome %s, custody %s and the last attempt", st, want, seal.CustodyOwner)
	}
	if strings.Contains(st.Raw, keyedReason) {
		t.Fatalf("the status names the provider's reason: %s", st.Raw)
	}
	return st
}
