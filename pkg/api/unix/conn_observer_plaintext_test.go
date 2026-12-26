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

package unix

import (
	"errors"
	"net"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
)

// countingConnObserver counts connection events; only its counts matter.
type countingConnObserver struct {
	apimodule.BaseModule
	opened, closed atomic.Int64
}

func (*countingConnObserver) Name() string                     { return "counting-conn-observer" }
func (o *countingConnObserver) ConnOpened(apimodule.Transport) { o.opened.Add(1) }
func (o *countingConnObserver) ConnClosed(apimodule.Transport) { o.closed.Add(1) }

var _ apimodule.ConnObserver = (*countingConnObserver)(nil)

// TestConnObserver_NoPlaintextConnectionToMiss: the observer is wired through
// the server's TLS credentials, unconditionally, because there is no plaintext
// path for it to miss. With an observer registered and no TLS config, Start
// still fails closed before binding the socket, so nothing is ever accepted
// unobserved.
func TestConnObserver_NoPlaintextConnectionToMiss(t *testing.T) {
	obs := &countingConnObserver{}
	socketPath := tempSocketPath(t)
	srv := NewServer(newMockKVService(), &mockAdminService{}, socketPath,
		WithServiceModules([]apimodule.ServiceModule{obs}))

	err := srv.Start()
	var tlsErr *TLSNotConfiguredError
	if !errors.As(err, &tlsErr) {
		srv.Stop()
		t.Fatalf("plaintext Start with an observer: got %T (%v), want *TLSNotConfiguredError", err, err)
	}
	if conn, derr := net.Dial("unix", socketPath); derr == nil {
		_ = conn.Close()
		t.Fatal("a plaintext socket was bound despite the refusal")
	}
	if o, c := obs.opened.Load(), obs.closed.Load(); o != 0 || c != 0 {
		t.Fatalf("observer saw opened=%d closed=%d on a server that never served", o, c)
	}
}
