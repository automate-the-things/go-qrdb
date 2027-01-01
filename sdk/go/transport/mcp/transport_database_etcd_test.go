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

package mcp

import (
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// etcdRecordingSvc keeps the etcd configuration the server was asked to store.
type etcdRecordingSvc struct {
	*mockDatabaseSvc
	got *database.EtcdConfig
}

func (s *etcdRecordingSvc) UpdateEtcdForTenant(ctx context.Context, name string, e *database.EtcdConfig) (*database.DatabaseInfo, error) {
	s.got = e
	return s.mockDatabaseSvc.UpdateEtcdForTenant(ctx, name, e)
}

// An etcd update replaces the whole configuration, so the client sends every
// field of the request: a URL list it left out would be removed on the server.
func TestUpdateDatabaseEtcd_SendsAdvertiseClientURLs(t *testing.T) {
	for _, tc := range []struct {
		name string
		urls []string
	}{
		{"several", []string{"https://db1.example.com:2379", "https://db2.example.com:2379"}},
		{"none", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := &etcdRecordingSvc{mockDatabaseSvc: newMockDatabaseSvc()}
			tr, cleanup := connectDatabaseInProcess(t, svc)
			defer cleanup()

			if _, err := tr.UpdateDatabaseEtcd(context.Background(), transport.UpdateDatabaseEtcdRequest{
				Name:                "db1",
				Enabled:             true,
				ListenAddr:          "127.0.0.1:2379",
				AdvertiseClientURLs: tc.urls,
			}); err != nil {
				t.Fatalf("UpdateDatabaseEtcd: %v", err)
			}
			want := &database.EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:2379", AdvertiseClientURLs: tc.urls}
			if !reflect.DeepEqual(svc.got, want) {
				t.Errorf("server received %+v, want %+v", svc.got, want)
			}
		})
	}
}
