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

package quic

import (
	"crypto/tls"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
)

// These tests close a regression pkg/clienttrust's dynamic client-auth trust
// pool would otherwise cause on this listener: GetConfigForClient's returned
// config REPLACES the connection's effective tls.Config wholesale, so a hook
// that clones from the pre-ALPN-pin config (the one shared with REST/gRPC/
// Unix/MCP) would serve the wrong ALPN list and fail every handshake that
// takes the dynamic path once a Key B login exists.

func TestQuicOnlyTLSConfig_PinsALPNWithNoDynamicHook(t *testing.T) {
	base := &tls.Config{NextProtos: []string{"h3", "h2", "http/1.1"}}
	got := quicOnlyTLSConfig(base)
	if len(got.NextProtos) != 1 || got.NextProtos[0] != wire.ProtocolV3 {
		t.Fatalf("NextProtos = %v, want [%s]", got.NextProtos, wire.ProtocolV3)
	}
	// base itself must be untouched: this listener's ALPN pin must never leak
	// back onto the config shared with REST/gRPC/Unix/MCP.
	if len(base.NextProtos) != 3 {
		t.Fatalf("base.NextProtos was mutated: %v", base.NextProtos)
	}
}

func TestQuicOnlyTLSConfig_WrapsDynamicHookAndReassertsALPN(t *testing.T) {
	keyBPool := &tls.Config{} // stand-in for a widened config pkg/clienttrust would return
	base := &tls.Config{
		NextProtos: []string{"h3", "h2", "http/1.1"}, // the shared, non-QUIC ALPN list
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return keyBPool, nil
		},
	}

	cfg := quicOnlyTLSConfig(base)
	if cfg.GetConfigForClient == nil {
		t.Fatal("expected the dynamic hook to be preserved (wrapped), not dropped")
	}

	got, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("wrapped GetConfigForClient: %v", err)
	}
	if got == keyBPool {
		t.Fatal("the wrapped hook returned the dynamic hook's own config: re-pinning its ALPN writes into a config other listeners serve (go-qrdb#741)")
	}
	if keyBPool.NextProtos != nil {
		t.Fatalf("the dynamic hook's own config was mutated: NextProtos = %v", keyBPool.NextProtos)
	}
	if len(got.NextProtos) != 1 || got.NextProtos[0] != wire.ProtocolV3 {
		t.Fatalf("the config returned by the dynamic hook must have its ALPN re-pinned to %s, got %v",
			wire.ProtocolV3, got.NextProtos)
	}
}

func TestQuicOnlyTLSConfig_WrappedHookPropagatesErrors(t *testing.T) {
	wantErr := errors.New("boom")
	base := &tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return nil, wantErr
		},
	}
	cfg := quicOnlyTLSConfig(base)
	_, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != wantErr {
		t.Fatalf("expected the dynamic hook's error to propagate unchanged, got %v", err)
	}
}

func TestQuicOnlyTLSConfig_WrappedHookNilConfigPassesThrough(t *testing.T) {
	// A pkg/clienttrust hook returns (nil, nil) to mean "keep the static
	// config unchanged" (no Key B provider installed yet, or a lookup
	// failure). The QUIC wrapper must not panic on a nil config.
	base := &tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return nil, nil
		},
	}
	cfg := quicOnlyTLSConfig(base)
	got, err := cfg.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got != nil {
		t.Fatalf("expected nil config to pass through unchanged, got %+v", got)
	}
}
