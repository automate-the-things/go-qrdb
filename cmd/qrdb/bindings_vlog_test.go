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

package main

import (
	"errors"
	"strings"
	"testing"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// The VlogBinding round trip against a working log service is in
// bindings_vlog_service_test.go, behind the qrdb_vlog tag of that service.

// TestVlogBinding_NotConnected fails every method before a connection.
func TestVlogBinding_NotConnected(t *testing.T) {
	b := NewVlogBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	calls := map[string]func() error{
		"Create": func() error {
			_, err := b.Create("", &vlogwire.CreateRequest{Log: "l", Origin: "example.com/l"})
			return err
		},
		"List":   func() error { _, err := b.List(""); return err },
		"Append": func() error { _, err := b.Append("", &vlogwire.AppendRequest{Log: "l"}); return err },
		"Get":    func() error { _, err := b.Get("", &vlogwire.GetRequest{Log: "l"}); return err },
		"ProveInclusion": func() error {
			_, err := b.ProveInclusion("", &vlogwire.InclusionRequest{Log: "l"})
			return err
		},
		"ProveConsistency": func() error {
			_, err := b.ProveConsistency("", &vlogwire.ConsistencyRequest{Log: "l"})
			return err
		},
		"Head":     func() error { _, err := b.Head("", &vlogwire.HeadRequest{Log: "l"}); return err },
		"SignHead": func() error { _, err := b.SignHead("", &vlogwire.LogRequest{Log: "l"}); return err },
		"AddCosignatures": func() error {
			_, err := b.AddCosignatures("", &vlogwire.AddCosignaturesRequest{Log: "l"})
			return err
		},
		"RotateKey": func() error { _, err := b.RotateKey("", &vlogwire.RotateKeyRequest{Log: "l"}); return err },
		"ExpireBodies": func() error {
			_, err := b.ExpireBodies("", &vlogwire.ExpireRequest{Log: "l"})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s succeeded without a connection", name)
		}
	}
}

// TestVlogBinding_CreateRequiresOrigin pins that the desktop binding refuses
// an empty origin with the service's error and never derives a default.
func TestVlogBinding_CreateRequiresOrigin(t *testing.T) {
	b := NewVlogBinding(testLogger(t), NewConnectionBinding(testLogger(t)))
	for name, req := range map[string]*vlogwire.CreateRequest{
		"nil request":  nil,
		"empty origin": {Log: "events"},
	} {
		_, err := b.Create("", req)
		var ide *sdk.VlogInvalidDescriptorError
		if !errors.As(err, &ide) {
			t.Fatalf("%s: err = %v, want *sdk.VlogInvalidDescriptorError", name, err)
		}
		if !strings.Contains(err.Error(), "origin must be non-empty") {
			t.Errorf("%s: err = %q, want the service's origin refusal", name, err)
		}
	}
}
