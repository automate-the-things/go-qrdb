// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package servertest

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/api/rest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

func ledgerRegistry(t *testing.T) *server.DatabaseServiceRegistry {
	t.Helper()
	dbs := server.NewDatabaseServiceRegistry("default")
	dbs.Register("ledger", &server.DatabaseServices{Name: "ledger"})
	return dbs
}

// A tenant named to HomeRegistry is served from its own home: a write in
// one of its databases reads back there, never in another tenant's, and a
// watch on the key sees it.
func TestHomeRegistry_ServesEachTenantFromItsHome(t *testing.T) {
	reg := HomeRegistry(t, ledgerRegistry(t), "acme", "globex")
	ctx := tenant.WithTenantID(context.Background(), "acme")

	watchSvc, err := reg.WatchService("acme", "ledger")
	if err != nil {
		t.Fatalf("WatchService(acme, ledger): %v", err)
	}
	w, err := watchSvc.Watch(ctx, "k")
	if err != nil {
		t.Fatalf("Watch: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	acme, err := reg.KVService("acme", "ledger")
	if err != nil {
		t.Fatalf("KVService(acme, ledger): %v", err)
	}
	if err := acme.Put(ctx, "k", []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := acme.Get(ctx, "k"); err != nil || string(got) != "v" {
		t.Fatalf("Get = %q, %v; want \"v\"", got, err)
	}

	select {
	case resp := <-w.Events():
		if len(resp.Events) != 1 || string(resp.Events[0].Kv.Key) != "k" || string(resp.Events[0].Kv.Value) != "v" {
			t.Fatalf("watch response = %+v; want one put of k=v", resp)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no watch event for the write")
	}

	globex, err := reg.KVService("globex", "ledger")
	if err != nil {
		t.Fatalf("KVService(globex, ledger): %v", err)
	}
	gctx := tenant.WithTenantID(context.Background(), "globex")
	if got, err := globex.Get(gctx, "k"); err == nil && got != nil {
		t.Fatalf("globex read acme's key: %q", got)
	}
}

// A tenant HomeRegistry was not given has no barrier, so it is refused
// rather than served from a shared store.
func TestHomeRegistry_RefusesAnUnknownTenant(t *testing.T) {
	reg := HomeRegistry(t, ledgerRegistry(t), "acme")
	_, err := reg.KVService("initech", "ledger")
	if err == nil {
		t.Fatal("KVService(initech, ledger) resolved a tenant with no barrier")
	}
	var unavailable *rest.IsolationBackendUnavailableError
	if errors.As(err, &unavailable) {
		t.Fatalf("KVService(initech, ledger) = %v; want the missing barrier refused, not a missing home backend", err)
	}
}

// fatalRecorder is the test's own testing.TB, except that Fatalf records
// the message and ends only the goroutine the helper runs on, so a test can
// check what a failed build reports.
type fatalRecorder struct {
	testing.TB
	msg string
}

func (r *fatalRecorder) Fatalf(format string, args ...any) {
	r.msg = fmt.Sprintf(format, args...)
	runtime.Goexit()
}

// A tenant named twice is refused by the real barrier registry on its
// second registration, and HomeRegistry fails the test naming that step
// instead of returning a registry.
func TestHomeRegistry_FailsTheTestWhenATenantDoesNotRegister(t *testing.T) {
	rec := &fatalRecorder{TB: t}
	var got service.Registry
	done := make(chan struct{})
	go func() {
		defer close(done)
		got = HomeRegistry(rec, ledgerRegistry(t), "acme", "acme")
	}()
	<-done
	if got != nil {
		t.Fatal("HomeRegistry returned a registry after a tenant failed to register")
	}
	if !strings.Contains(rec.msg, "servertest: RegisterTenantDefault(acme)") {
		t.Fatalf("failure = %q; want it to name RegisterTenantDefault(acme)", rec.msg)
	}
}
