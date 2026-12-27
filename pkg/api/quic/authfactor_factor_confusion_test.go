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
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/authfactorstest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestAuthFactorVerify_CallerFactorNameCannotOverrideEnrollment is go-qrdb#577
// on the QUIC transport: the authfactor.Verify frame naming a permissive
// factor for a strict-factor enrollment is refused with StatusInvalidArgument
// and the permissive factor is never consulted. The real service backs the
// server.
func TestAuthFactorVerify_CallerFactorNameCannotOverrideEnrollment(t *testing.T) {
	ctx := context.Background()
	strict := authfactorstest.New("piv")
	weak := authfactorstest.NewPermissive("presence")
	svc, err := service.NewAuthFactorService(service.AuthFactorServiceConfig{
		Factors: []authfactors.Factor{strict, weak},
		KV:      kvstore.NewMemoryKVStore(),
	})
	if err != nil {
		t.Fatalf("NewAuthFactorService: %v", err)
	}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithAuthFactorService(svc))

	enr, err := svc.EnrollFactor(ctx, "piv", "custodian", authfactors.EnrollParams{})
	if err != nil {
		t.Fatalf("EnrollFactor: %v", err)
	}
	verify := func(factorName string, value func(nonce []byte) []byte) error {
		c, err := svc.ChallengeFactor(ctx, enr.EnrollmentID)
		if err != nil {
			t.Fatalf("ChallengeFactor: %v", err)
		}
		payload, err := json.Marshal(quicVerifyFactorRequest{
			FactorName: factorName, ChallengeID: c.ChallengeID, Value: value(c.Nonce),
		})
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		_, err = srv.handleAuthFactorVerify(ctx, payload)
		return err
	}

	err = verify("presence", func([]byte) []byte { return []byte("anything") })
	var mm *authfactors.FactorMismatchError
	if !errors.As(err, &mm) {
		t.Fatalf("verify through the permissive factor: %v, want *authfactors.FactorMismatchError", err)
	}
	if got, _ := mapServiceError(err); got != wire.StatusInvalidArgument {
		t.Fatalf("status = %s, want %s", wire.StatusName(got), wire.StatusName(wire.StatusInvalidArgument))
	}
	if weak.Verifies() != 0 {
		t.Fatalf("the caller-named factor's Verify ran %d times", weak.Verifies())
	}

	if err := verify("piv", strict.Respond); err != nil {
		t.Fatalf("verify through the enrolled factor: %v", err)
	}
}
