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

func TestTypeStringValues(t *testing.T) {
	tests := []struct {
		name string
		typ  Type
		want string
	}{
		{"TypeKV", TypeKV, "kv"},
		{"TypeVector", TypeVector, "vector"},
		{"TypeTimeSeries", TypeTimeSeries, "timeseries"},
		{"TypeSystem", TypeSystem, "system"},
		{"TypeUser", TypeUser, "user"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(tt.typ); got != tt.want {
				t.Errorf("Type = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestShardIDConstants(t *testing.T) {
	tests := []struct {
		name string
		got  uint64
		want uint64
	}{
		{"ShardKV", ShardKV, 1},
		{"ShardVector", ShardVector, 2},
		{"ShardTimeSeries", ShardTimeSeries, 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("%s = %d, want %d", tt.name, tt.got, tt.want)
			}
		})
	}
}

func TestReservedRangeConstants(t *testing.T) {
	tests := []struct {
		name string
		got  uint64
		want uint64
	}{
		{"CoreEngineMin", CoreEngineMin, 1},
		{"CoreEngineMax", CoreEngineMax, 99},
		{"SystemMin", SystemMin, 100},
		{"SystemMax", SystemMax, 199},
		{"InfraMin", InfraMin, 200},
		{"InfraMax", InfraMax, 299},
		{"UserMin", UserMin, 1000},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("%s = %d, want %d", tt.name, tt.got, tt.want)
			}
		})
	}
}
