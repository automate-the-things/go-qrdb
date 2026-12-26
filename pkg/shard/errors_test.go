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

package shard

import "testing"

func TestErrorMessagePrefixes(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want string
	}{
		{
			"ShardAlreadyRegistered",
			&ShardAlreadyRegisteredError{ShardID: 1},
			"shard: already registered: 1",
		},
		{
			"ShardNotRegistered",
			&ShardNotRegisteredError{ShardID: 2},
			"shard: not registered: 2",
		},
		{
			"InvalidShardID",
			&InvalidShardIDError{ShardID: 3},
			"shard: invalid shard ID: 3",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := tt.err.Error(); got != tt.want {
				t.Errorf("Error() = %q, want %q", got, tt.want)
			}
		})
	}
}
