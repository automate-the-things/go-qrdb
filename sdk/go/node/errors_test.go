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

package node

import (
	"errors"
	"testing"
)

func TestNodeErrors_MessagesAndCauses(t *testing.T) {
	cause := errors.New("boom")
	for name, tc := range map[string]struct {
		err  error
		want string
	}{
		"storage":         {&StorageCreateError{Backend: "pebble", Err: cause}, "node: failed to create storage backend pebble: boom"},
		"engine":          {&EngineCreateError{Engine: "mvcc", Err: cause}, "node: failed to create engine mvcc: boom"},
		"services":        {&ServicesCreateError{Err: cause}, "node: failed to build services: boom"},
		"server":          {&ServerCreateError{Err: cause}, "node: failed to start server: boom"},
		"host":            {&HostCreateError{Err: cause}, "node: failed to create clustered host: boom"},
		"config":          {&ConfigError{Field: "raft.data_dir", Message: "is required", Err: cause}, "node: config error: raft.data_dir is required"},
		"client":          {&ClientCreateError{Err: cause}, "node: failed to create SDK client: boom"},
		"unseal":          {&UnsealError{Err: cause}, "node: failed to unseal barrier: boom"},
		"login":           {&LoginWiringError{Err: cause}, "node: failed to wire unified-login ceremony: boom"},
		"auth factor":     {&AuthFactorWiringError{Err: cause}, "node: failed to wire AuthFactorService from FactorRegistry: boom"},
		"pending cert":    {&PendingAdminCertWriteError{Err: cause}, "node: failed to record the pending admin certificate: boom"},
		"tenant infra":    {&TenantInfraError{Err: cause}, "node: failed to build tenant infrastructure: boom"},
		"abac":            {&ABACWiringError{Err: cause}, "node: failed to wire ABAC authorization decorator: boom"},
		"auth middleware": {&AuthMiddlewareWiringError{Err: cause}, "node: failed to wire auth middleware for the multi-protocol server: boom"},
		"cluster join":    {&ClusterJoinError{Err: cause}, "node: cluster join: boom"},
	} {
		t.Run(name, func(t *testing.T) {
			if got := tc.err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
			if !errors.Is(tc.err, cause) {
				t.Errorf("errors.Is(%T, cause) = false; the cause must unwrap", tc.err)
			}
		})
	}
}
