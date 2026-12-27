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

package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// databaseOwner is a call by an admin of acme, which owns the keyed database.
func databaseOwner() context.Context {
	return auth.WithIdentity(tenant.WithTenantID(context.Background(), "acme"), &auth.Identity{Subject: "alice", TenantID: "acme"})
}

func keyedStatus(t *testing.T, svc service.DatabaseServicer) *service.DatabaseBarrierStatusInfo {
	t.Helper()
	st, err := svc.DatabaseBarrierStatus(databaseOwner(), "vault")
	if err != nil {
		t.Fatalf("DatabaseBarrierStatus: %v", err)
	}
	return st
}

func TestDatabaseBarrierStatus_ProviderFields(t *testing.T) {
	d := servicetest.NewKeyedDatabases(t)
	d.Provider.SetCustody(seal.CustodyOwner)
	d.Create(t, "acme", "vault")

	released := keyedStatus(t, d.Service)
	if released.KeyProvider == nil || released.KeyProvider.Outcome != string(seal.BarrierKeyReleased) ||
		released.KeyProvider.Custody != seal.CustodyOwner.String() || released.KeyProvider.AttemptedAt.IsZero() {
		t.Fatalf("status after a create = %+v", released.KeyProvider)
	}

	d.Restart(t)
	if st := keyedStatus(t, d.Service); !st.Sealed || st.KeyProvider != nil {
		t.Fatalf("status before the provider is asked = sealed %v, %+v", st.Sealed, st.KeyProvider)
	}
	for _, tc := range []struct {
		fault func()
		want  seal.BarrierKeyOutcome
	}{
		{func() { d.Provider.Refuse("pcr 7 mismatch on host-9") }, seal.BarrierKeyRefused},
		{d.Provider.TakeDown, seal.BarrierKeyUnavailable},
	} {
		tc.fault()
		if err := d.Service.UnsealDatabase(databaseOwner(), "vault", seal.Credentials{}); err == nil {
			t.Fatalf("an unseal opened the database with the provider %s", tc.want)
		}
		st := keyedStatus(t, d.Service)
		if !st.Sealed || st.KeyProvider == nil || st.KeyProvider.Outcome != string(tc.want) || st.KeyProvider.AttemptedAt.IsZero() {
			t.Fatalf("status = sealed %v, %+v, want sealed and %s", st.Sealed, st.KeyProvider, tc.want)
		}
		raw, err := json.Marshal(st)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(raw), "pcr 7") {
			t.Fatalf("the status names the provider's reason: %s", raw)
		}
	}
}

// The service's own seal is what a restart must respect, and its unseal what
// ends it.
func TestSealOwnedDatabase_PersistsOwnerSeal(t *testing.T) {
	d := servicetest.NewKeyedDatabases(t)
	d.Create(t, "acme", "vault")
	d.Create(t, "acme", "beside")
	if err := d.Service.SealDatabase(databaseOwner(), "vault"); err != nil {
		t.Fatalf("SealDatabase: %v", err)
	}

	for range 2 {
		d.Restart(t)
		d.Poll()
		if !keyedStatus(t, d.Service).Sealed {
			t.Fatal("a restart opened the database its owner sealed")
		}
		st, err := d.Service.DatabaseBarrierStatus(databaseOwner(), "beside")
		if err != nil || st.Sealed {
			t.Fatalf("the database beside it stayed sealed: %v", err)
		}
	}

	var refused *database.ProviderBarrierKeyRefusedError
	key := seal.MustCredentials(context.Background(), []byte("a key"))
	if err := d.Service.UnsealDatabase(databaseOwner(), "vault", key); !errors.As(err, &refused) {
		t.Fatalf("unseal with a key = %v, want *database.ProviderBarrierKeyRefusedError", err)
	}
	if err := d.Service.UnsealDatabase(databaseOwner(), "vault", seal.Credentials{}); err != nil {
		t.Fatalf("the owner's unseal: %v", err)
	}
	d.Restart(t)
	d.Poll()
	if keyedStatus(t, d.Service).Sealed {
		t.Fatal("the owner's unseal did not end the seal: the next restart stayed sealed")
	}
}
