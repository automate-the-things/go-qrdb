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

package rest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestRotateAuthFactor_refusesAnAddCondition pins that a rotation naming an
// add condition is refused before it leaves the client: the zero Transport
// has no HTTP client, so reaching the wire would panic.
func TestRotateAuthFactor_refusesAnAddCondition(t *testing.T) {
	version := uint64(3)
	for name, newFactor := range map[string]transport.AuthFactorAddRequest{
		"if-no-active-type": {Type: "piv", IfNoActiveType: true},
		"expected-version":  {Type: "piv", ExpectedFactorSetVersion: &version},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := (&Transport{}).RotateAuthFactor(context.Background(), &transport.AuthFactorRotateRequest{OldFactorID: "f-1", NewFactor: newFactor})
			if _, ok := errors.AsType[*auth.InvalidFactorError](err); !ok {
				t.Fatalf("err = %v, want an InvalidFactorError", err)
			}
			if reqErr, ok := errors.AsType[*transport.RequestError](err); !ok || reqErr.Method != "RotateAuthFactor" {
				t.Fatalf("err = %T %v, want a RotateAuthFactor RequestError", err, err)
			}
		})
	}
}
