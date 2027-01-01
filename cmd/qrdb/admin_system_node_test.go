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
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestAdminSystemNode_Commands proves each command that says of a node that it
// is the system tenant's reaches the service with that value, and that
// --withdraw says the opposite.
func TestAdminSystemNode_Commands(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"join-token", "mint", "node-7", "--system-node"}, "mint node-7 true"},
		{[]string{"join-request", "approve", "req-1", "--node-id", "node-7", "--system-node"}, "approve node-7 true"},
		{[]string{"member", "system-node", "7"}, "set 7 true"},
		{[]string{"member", "system-node", "7", "--withdraw"}, "set 7 false"},
	} {
		t.Run(strings.Join(tc.args, " "), func(t *testing.T) {
			var got string
			admin := &fnAdminService{
				mintJoinTokenFn: func(_ context.Context, nodeID string, _ time.Duration, systemNode bool) (string, time.Time, error) {
					got = fmt.Sprintf("mint %s %t", nodeID, systemNode)
					return "token", time.Now().Add(time.Hour), nil
				},
				approveJoinRequestFn: func(_ context.Context, _, nodeID string, systemNode bool) error {
					got = fmt.Sprintf("approve %s %t", nodeID, systemNode)
					return nil
				},
				setSystemNodeFn: func(_ context.Context, replicaID uint64, systemNode bool) error {
					got = fmt.Sprintf("set %d %t", replicaID, systemNode)
					return nil
				},
			}
			if _, err := executeAdminCmd(t, admin, tc.args...); err != nil {
				t.Fatalf("admin %v: %v", tc.args, err)
			}
			if got != tc.want {
				t.Fatalf("service received %q, want %q", got, tc.want)
			}
		})
	}
}

// TestAdminMemberSystemNode_Refusals: a replica number that is none is refused
// before a request, and the server's refusal is returned.
func TestAdminMemberSystemNode_Refusals(t *testing.T) {
	calls := 0
	admin := &fnAdminService{setSystemNodeFn: func(context.Context, uint64, bool) error {
		calls++
		return errors.New("no such member")
	}}

	_, err := executeAdminCmd(t, admin, "member", "system-node", "seven")
	var invalid *InvalidReplicaIDError
	if !errors.As(err, &invalid) || calls != 0 {
		t.Fatalf("system-node seven = %v after %d calls, want *InvalidReplicaIDError and none", err, calls)
	}
	if _, err := executeAdminCmd(t, admin, "member", "system-node", "7"); err == nil || !strings.Contains(err.Error(), "no such member") {
		t.Fatalf("system-node 7 = %v, want the server's refusal", err)
	}
}
