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

//go:build qrdb_etcd

package server

import (
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The tests below cover go-qrdb#2015 on the paths the review of #2069 named:
// REST PATCH /v1/databases/{name}/etcd on a started Server, which used to
// call the orchestrator directly and now reaches it through the manager's
// EtcdObserver, and a notification that races Server.Stop.

// startEtcdRESTServer is startEtcdPathServer with REST on, serving the
// database service over mgr that every transport calls.
func startEtcdRESTServer(t *testing.T, mgr *database.Manager) *etcdPathServer {
	t.Helper()
	return startEtcdPathServerWith(t, testConfig(t, true, false), mgr,
		WithDatabaseService(service.NewDatabaseService(mgr)))
}

// patchEtcd sends REST PATCH /v1/databases/app/etcd with body to srv as
// acme, and returns the response status.
func patchEtcd(t *testing.T, srv *etcdPathServer, body string) int {
	t.Helper()
	tlsCfg := srv.clientTLS.Clone()
	hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	t.Cleanup(hc.CloseIdleConnections)
	req, err := http.NewRequest(http.MethodPatch, "https://"+srv.RESTAddr()+"/v1/databases/app/etcd", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("PATCH etcd: %v", err)
	}
	msg, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	t.Logf("PATCH %s: %d %s", body, resp.StatusCode, msg)
	return resp.StatusCode
}

// TestEtcdListener_RESTPatchEnablesAndDisables replaces the handler tests
// that checked the REST server's own etcd callback: the PATCH now reaches
// the listener through the manager, so it is checked on a started Server.
func TestEtcdListener_RESTPatchEnablesAndDisables(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdRESTServer(t, mgr)
	if srv.RESTAddr() == "" {
		t.Fatal("REST not running")
	}
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	assertEtcdStopped(t, srv, "")

	if code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"127.0.0.1:0"}`); code != http.StatusOK {
		t.Fatalf("PATCH enable = %d, want 200", code)
	}
	addr := assertEtcdServing(t, srv)

	if code := patchEtcd(t, srv, `{"enabled":false}`); code != http.StatusOK {
		t.Fatalf("PATCH disable = %d, want 200", code)
	}
	assertEtcdStopped(t, srv, addr)
}

// TestEtcdListener_RESTPatchListenerFailureIsAnError proves a listener that
// cannot start -- its address is taken -- reaches the REST caller as an
// error status, not a 200 for a setting the node does not serve.
func TestEtcdListener_RESTPatchListenerFailureIsAnError(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdRESTServer(t, mgr)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = taken.Close() })

	code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"`+taken.Addr().String()+`"}`)
	if code < http.StatusBadRequest {
		t.Fatalf("PATCH enable on a taken port = %d, want an error status", code)
	}
	assertEtcdStopped(t, srv, "")

	// The same PATCH on a free address succeeds, so the error above was the
	// listener's and not the route's.
	if code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"127.0.0.1:0"}`); code != http.StatusOK {
		t.Fatalf("PATCH enable on a free port = %d, want 200", code)
	}
	assertEtcdServing(t, srv)
}

// TestEtcdListener_NotificationRacingStopLeavesNoListener holds a
// notification after the manager handed it to the server's observer and
// before the observer applies it, stops the server meanwhile, and then lets
// the notification go on: the stopped server must not start a listener, and
// the address must stay free.
func TestEtcdListener_NotificationRacingStopLeavesNoListener(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	// The barrier sits where notifyEtcd has loaded the observer and not yet
	// called it: the server's own observer, applyEtcdConfig, runs after it.
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	mgr.SetEtcdObserver(func(tenantID, name string, cfg *database.EtcdConfig) error {
		once.Do(func() { close(entered) })
		<-release
		return srv.applyEtcdConfig(tenantID, name, cfg)
	})

	addr := freeTCPAddr(t)
	errc := make(chan error, 1)
	go func() {
		errc <- mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", &database.EtcdConfig{Enabled: true, ListenAddr: addr})
	}()
	<-entered
	srv.Stop()
	close(release)
	if err := <-errc; !errors.Is(err, errEtcdServerStopped) {
		t.Fatalf("UpdateEtcdForTenant racing Stop = %v, want %v", err, errEtcdServerStopped)
	}

	assertEtcdStopped(t, srv, addr)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen on %s after Stop: %v (a listener kept the port)", addr, err)
	}
	_ = l.Close()
}
