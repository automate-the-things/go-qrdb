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

package grpc

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
)

// plaintextObserver counts connection events; only its counts matter.
type plaintextObserver struct {
	apimodule.BaseModule
	opened, closed atomic.Int64
}

func (*plaintextObserver) Name() string                     { return "plaintext-observer" }
func (o *plaintextObserver) ConnOpened(apimodule.Transport) { o.opened.Add(1) }
func (o *plaintextObserver) ConnClosed(apimodule.Transport) { o.closed.Add(1) }

var _ apimodule.ConnObserver = (*plaintextObserver)(nil)

// TestConnObserver_NoPlaintextConnectionToMiss: the observer is wired through
// the server's TLS credentials, unconditionally, because there is no plaintext
// path for it to miss. With an observer registered and no TLS config, Start
// still fails closed before binding a listener, so nothing is ever accepted
// unobserved.
func TestConnObserver_NoPlaintextConnectionToMiss(t *testing.T) {
	obs := &plaintextObserver{}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithServiceModules([]apimodule.ServiceModule{obs}))

	err := srv.Start()
	var tlsErr *TLSNotConfiguredError
	if !errors.As(err, &tlsErr) {
		srv.Stop()
		t.Fatalf("plaintext Start with an observer: got %T (%v), want *TLSNotConfiguredError", err, err)
	}
	if srv.Addr() != "127.0.0.1:0" && srv.Addr() != "" {
		t.Fatalf("a plaintext listener was bound at %s despite the refusal", srv.Addr())
	}
	if o, c := obs.opened.Load(), obs.closed.Load(); o != 0 || c != 0 {
		t.Fatalf("observer saw opened=%d closed=%d on a server that never served", o, c)
	}
}
