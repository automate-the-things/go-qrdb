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

package config

import (
	"testing"
	"time"
)

func TestParsePendingUserSweepInterval_Values(t *testing.T) {
	tests := []struct {
		in      string
		want    time.Duration
		refused bool
	}{
		{in: "", want: DefaultPendingUserSweepInterval},
		{in: "  ", want: DefaultPendingUserSweepInterval},
		{in: "off", want: -1},
		{in: " 90s ", want: 90 * time.Second},
		{in: "0s", refused: true},
		{in: "-1m", refused: true},
		{in: "soon", refused: true},
	}
	for _, tt := range tests {
		got, err := ParsePendingUserSweepInterval(tt.in)
		if (err != nil) != tt.refused {
			t.Errorf("ParsePendingUserSweepInterval(%q) error = %v, want refused %v", tt.in, err, tt.refused)
		}
		if got != tt.want {
			t.Errorf("ParsePendingUserSweepInterval(%q) = %v, want %v", tt.in, got, tt.want)
		}
	}
}

func TestRevocationCacheTTLDuration(t *testing.T) {
	tests := []struct {
		in      string
		want    time.Duration
		refused bool
	}{
		{in: "", want: 30 * time.Second},
		{in: " 5s ", want: 5 * time.Second},
		{in: "0s", want: 0},
		{in: "soon", refused: true},
	}
	for _, tt := range tests {
		got, err := AuthConfig{RevocationCacheTTL: tt.in}.RevocationCacheTTLDuration()
		if (err != nil) != tt.refused {
			t.Errorf("RevocationCacheTTL %q: error = %v, want refused %v", tt.in, err, tt.refused)
		}
		if got != tt.want {
			t.Errorf("RevocationCacheTTL %q = %v, want %v", tt.in, got, tt.want)
		}
	}
}
