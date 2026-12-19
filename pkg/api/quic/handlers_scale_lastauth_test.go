// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package quic

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// errScaleStore is the database service's refusal of a scale.
var errScaleStore = errors.New("database: replica count out of range")

// scaleFailingDatabaseService refuses every scale with err.
type scaleFailingDatabaseService struct {
	*mockDatabaseService
	err error
}

func (m *scaleFailingDatabaseService) ScaleForTenant(context.Context, string, int) (*database.DatabaseInfo, error) {
	return nil, m.err
}

func TestHandleDatabaseScale(t *testing.T) {
	ok := newTestServer(nil, nil, WithDatabaseService(&mockDatabaseService{}))

	t.Run("scales", func(t *testing.T) {
		resp, err := ok.handleDatabaseScale(context.Background(), []byte(`{"name":"orders","targetReplicas":3}`))
		if err != nil || !json.Valid(resp) {
			t.Fatalf("resp = %s, err = %v", resp, err)
		}
	})
	t.Run("name required", func(t *testing.T) {
		_, err := ok.handleDatabaseScale(context.Background(), []byte(`{"targetReplicas":3}`))
		var ia *InvalidArgumentError
		if !errors.As(err, &ia) {
			t.Fatalf("err = %v, want InvalidArgumentError", err)
		}
	})
	t.Run("malformed payload", func(t *testing.T) {
		_, err := ok.handleDatabaseScale(context.Background(), []byte(`{`))
		var ue *UnmarshalError
		if !errors.As(err, &ue) {
			t.Fatalf("err = %v, want UnmarshalError", err)
		}
	})
	t.Run("service refuses", func(t *testing.T) {
		srv := newTestServer(nil, nil, WithDatabaseService(&scaleFailingDatabaseService{&mockDatabaseService{}, errScaleStore}))
		_, err := srv.handleDatabaseScale(context.Background(), []byte(`{"name":"orders","targetReplicas":99}`))
		if !errors.Is(err, errScaleStore) {
			t.Fatalf("err = %v, want the service's error", err)
		}
	})
}

// An update's lastAuth is RFC 3339 and reaches the store in UTC; any other
// form is a malformed request that never reaches the store.
func TestHandleUpdateUser_LastAuth(t *testing.T) {
	var seen *time.Time
	reached := false
	users := &mockUserService{
		updateUserFn: func(_ context.Context, req *user.UpdateUserRequest) (*user.User, error) {
			reached = true
			seen = req.LastAuth
			return &user.User{ID: req.ID}, nil
		},
	}
	srv := newTestServer(nil, nil, WithUserService(users))

	if _, err := srv.handleUpdateUser(context.Background(), []byte(`{"id":4,"lastAuth":"2026-12-05T10:00:00+01:00"}`)); err != nil {
		t.Fatalf("update: %v", err)
	}
	want := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	if seen == nil || !seen.Equal(want) || seen.Location() != time.UTC {
		t.Fatalf("store saw lastAuth %v, want %v", seen, want)
	}

	reached = false
	_, err := srv.handleUpdateUser(context.Background(), []byte(`{"id":4,"lastAuth":"yesterday"}`))
	var ue *UnmarshalError
	if !errors.As(err, &ue) || reached {
		t.Fatalf("err = %v (store reached %v); want UnmarshalError before the store", err, reached)
	}
}

func TestFactorsToWire(t *testing.T) {
	if got := factorsToWire(nil); got != nil {
		t.Fatalf("factorsToWire(nil) = %v, want nil", got)
	}
	got := factorsToWire([]transport.FactorMetadata{
		{ID: "f1", FactorName: "totp", CreatedAt: "2026-12-05T09:00:00Z"},
		{ID: "f2", FactorName: "webauthn"},
	})
	want := []factorMetadataWire{
		{ID: "f1", FactorName: "totp", CreatedAt: "2026-12-05T09:00:00Z"},
		{ID: "f2", FactorName: "webauthn"},
	}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("factorsToWire = %v, want %v", got, want)
	}
}
