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

func TestResolveTableDriven(t *testing.T) {
	r := NewResolver()
	tests := []struct {
		name    string
		shardID uint64
		want    Type
	}{
		{"KV engine", ShardKV, TypeKV},
		{"Vector engine", ShardVector, TypeVector},
		{"TimeSeries engine", ShardTimeSeries, TypeTimeSeries},
		{"Core engine lower default", 4, TypeKV},
		{"Core engine upper bound", 99, TypeKV},
		{"System lower bound", 100, TypeSystem},
		{"System upper bound", 199, TypeSystem},
		{"Infra lower bound", 200, TypeSystem},
		{"Infra upper bound", 299, TypeSystem},
		{"Gap 300", 300, TypeUser},
		{"Gap 500", 500, TypeUser},
		{"Gap 999", 999, TypeUser},
		{"User lower bound", 1000, TypeUser},
		{"User high", 100000, TypeUser},
		{"Zero as user", 0, TypeUser},
		{"Max uint64", ^uint64(0), TypeUser},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := r.Resolve(tt.shardID); got != tt.want {
				t.Errorf("Resolve(%d) = %q, want %q", tt.shardID, got, tt.want)
			}
		})
	}
}
