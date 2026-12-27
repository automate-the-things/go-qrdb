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

package server_test

import (
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	sdkserver "github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

// gaugeModule is the module a composing host writes against the SDK alone:
// an active-connection gauge fed by the ModuleConnObserver hook.
type gaugeModule struct {
	sdkserver.BaseModule
	active atomic.Int64
}

func (m *gaugeModule) Name() string                         { return "gauge" }
func (m *gaugeModule) ConnOpened(sdkserver.ModuleTransport) { m.active.Add(1) }
func (m *gaugeModule) ConnClosed(sdkserver.ModuleTransport) { m.active.Add(-1) }

// Compile-time: a module written against the SDK names is the server's
// observer — the aliases are the pkg/apimodule declarations, not copies.
var (
	_ sdkserver.ServiceModule      = (*gaugeModule)(nil)
	_ sdkserver.ModuleConnObserver = (*gaugeModule)(nil)
	_ apimodule.ConnObserver       = (*gaugeModule)(nil)
	_ apimodule.Transport          = sdkserver.ModuleTransportQUIC
)

// TestSDK_ModuleTransports_AreTheServerTransports pins each SDK transport
// name to the value the server reports.
func TestSDK_ModuleTransports_AreTheServerTransports(t *testing.T) {
	pairs := map[sdkserver.ModuleTransport]apimodule.Transport{
		sdkserver.ModuleTransportGRPC:  apimodule.TransportGRPC,
		sdkserver.ModuleTransportUnix:  apimodule.TransportUnix,
		sdkserver.ModuleTransportREST:  apimodule.TransportREST,
		sdkserver.ModuleTransportHTTP3: apimodule.TransportHTTP3,
		sdkserver.ModuleTransportMCP:   apimodule.TransportMCP,
		sdkserver.ModuleTransportQUIC:  apimodule.TransportQUIC,
	}
	if len(pairs) != 6 {
		t.Fatalf("%d distinct transports, want 6", len(pairs))
	}
	for sdkValue, pkgValue := range pairs {
		if sdkValue != pkgValue {
			t.Errorf("sdk %q != server %q", sdkValue, pkgValue)
		}
	}
}

// TestSDK_ModuleConnObserver_IsPickedUpByTheServer is the behaviour: the
// server's collection step (what every listener runs at Start) recognises an
// SDK-written module as an observer, and events it routes reach the gauge,
// balanced.
func TestSDK_ModuleConnObserver_IsPickedUpByTheServer(t *testing.T) {
	m := &gaugeModule{}
	observers := apimodule.ConnObserversOf([]sdkserver.ServiceModule{m})
	if len(observers) != 1 {
		t.Fatalf("the server found %d observers in an SDK-written module, want 1", len(observers))
	}
	closeA := observers.Open(sdkserver.ModuleTransportMCP)
	closeB := observers.Open(sdkserver.ModuleTransportQUIC)
	if got := m.active.Load(); got != 2 {
		t.Fatalf("active = %d after two opens, want 2", got)
	}
	closeA()
	closeB()
	closeB()
	if got := m.active.Load(); got != 0 {
		t.Fatalf("active = %d after closing both, want 0", got)
	}
}
