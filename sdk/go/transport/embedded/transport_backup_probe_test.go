// Copyright (c) 2025 Jeremy Hahn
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

package embedded

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// failingCapabilitiesAdmin is a node whose capabilities probe fails.
type failingCapabilitiesAdmin struct {
	mockAdminService
}

func (*failingCapabilitiesAdmin) Capabilities(context.Context) (*capabilities.Capabilities, error) {
	return nil, errSentinel
}

// shardErrorBackupService restores with per-shard errors.
type shardErrorBackupService struct {
	service.BackupServicer
	sent int
}

func (s *shardErrorBackupService) RestoreBackup(context.Context, service.RestoreOptions) (*service.RestoreResult, error) {
	s.sent++
	return &service.RestoreResult{
		BackupID:       "b1",
		ShardsRestored: 1,
		Duration:       time.Second,
		Errors:         []service.ShardError{{ShardID: 2, Message: "checksum"}, {ShardID: 3, Message: "missing"}},
	}, nil
}

// TestTransportBackup_ScopeProbeFailureRefuses: a scoped request whose
// capabilities probe cannot be answered -- the probe fails, or the
// transport has no admin service to ask -- is refused and never reaches
// the backup service.
func TestTransportBackup_ScopeProbeFailureRefuses(t *testing.T) {
	scoped := &transport.BackupRequest{Destination: "d", Tenants: []string{"acme"}}

	t.Run("probe error", func(t *testing.T) {
		backups := &countingBackupService{}
		tr, err := New(newMockKVService(), &failingCapabilitiesAdmin{}, WithBackupService(backups))
		if err != nil {
			t.Fatalf("New transport: %v", err)
		}
		if _, err := tr.CreateBackup(context.Background(), scoped); err == nil {
			t.Fatal("a failed capabilities probe must refuse a scoped backup")
		}
		if backups.sent != 0 {
			t.Fatalf("%d requests reached the backup service; want none", backups.sent)
		}
	})

	t.Run("no admin service", func(t *testing.T) {
		backups := &countingBackupService{}
		tr := newExtTransport(t, WithBackupService(backups))
		tr.adminSvc = nil
		_, err := tr.CreateBackup(context.Background(), scoped)
		var unsupported *transport.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("want *CapabilityUnsupportedError, got %T: %v", err, err)
		}
		if backups.sent != 0 {
			t.Fatalf("%d requests reached the backup service; want none", backups.sent)
		}
	})
}

// TestTransportRestoreBackup_CarriesShardErrors: a restore's per-shard
// errors reach the caller in order.
func TestTransportRestoreBackup_CarriesShardErrors(t *testing.T) {
	backups := &shardErrorBackupService{}
	tr := newExtTransport(t, WithBackupService(backups))
	res, err := tr.RestoreBackup(context.Background(), &transport.RestoreRequest{BackupID: "b1"})
	if err != nil {
		t.Fatalf("RestoreBackup: %v", err)
	}
	want := []transport.ShardError{{ShardID: 2, Message: "checksum"}, {ShardID: 3, Message: "missing"}}
	if res.BackupID != "b1" || res.ShardsRestored != 1 || res.Duration != time.Second || !reflect.DeepEqual(res.Errors, want) {
		t.Fatalf("restore result = %+v, want shard errors %+v", res, want)
	}
}
