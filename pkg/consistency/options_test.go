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

package consistency

import "testing"

func TestDefaultReadOptionsConsistency(t *testing.T) {
	opts := DefaultReadOptions()
	if opts.Consistency != Linearizable {
		t.Errorf("DefaultReadOptions().Consistency = %v, want %v", opts.Consistency, Linearizable)
	}
}

func TestDefaultReadOptionsTimeout(t *testing.T) {
	opts := DefaultReadOptions()
	if opts.Timeout != 5000 {
		t.Errorf("DefaultReadOptions().Timeout = %d, want %d", opts.Timeout, 5000)
	}
}

func TestValidateValidOptions(t *testing.T) {
	tests := []struct {
		name string
		opts ReadOptions
	}{
		{
			name: "strong with positive timeout",
			opts: ReadOptions{Consistency: Strong, Timeout: 1000},
		},
		{
			name: "linearizable with positive timeout",
			opts: ReadOptions{Consistency: Linearizable, Timeout: 5000},
		},
		{
			name: "eventual with positive timeout",
			opts: ReadOptions{Consistency: Eventual, Timeout: 3000},
		},
		{
			name: "zero timeout is valid",
			opts: ReadOptions{Consistency: Linearizable, Timeout: 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.opts.Validate(); err != nil {
				t.Errorf("Validate() returned unexpected error: %v", err)
			}
		})
	}
}

func TestValidateInvalidLevel(t *testing.T) {
	tests := []struct {
		name  string
		level Level
	}{
		{
			name:  "negative level",
			level: Level(-1),
		},
		{
			name:  "out of range level",
			level: Level(99),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := ReadOptions{Consistency: tt.level, Timeout: 1000}
			err := opts.Validate()
			if err == nil {
				t.Fatalf("Validate() expected error for invalid level %d, got nil", tt.level)
			}
			if _, ok := err.(*InvalidLevelError); !ok {
				t.Errorf("Validate() error type = %T, want *InvalidLevelError", err)
			}
		})
	}
}

func TestValidateNegativeTimeout(t *testing.T) {
	tests := []struct {
		name    string
		timeout int64
	}{
		{
			name:    "negative one",
			timeout: -1,
		},
		{
			name:    "large negative",
			timeout: -9999,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := ReadOptions{Consistency: Linearizable, Timeout: tt.timeout}
			err := opts.Validate()
			if err == nil {
				t.Fatalf("Validate() expected error for timeout %d, got nil", tt.timeout)
			}
			ite, ok := err.(*InvalidTimeoutError)
			if !ok {
				t.Fatalf("Validate() error type = %T, want *InvalidTimeoutError", err)
			}
			if ite.Timeout != tt.timeout {
				t.Errorf("InvalidTimeoutError.Timeout = %d, want %d", ite.Timeout, tt.timeout)
			}
		})
	}
}

func TestValidateInvalidLevelTakesPrecedenceOverNegativeTimeout(t *testing.T) {
	opts := ReadOptions{Consistency: Level(-1), Timeout: -100}
	err := opts.Validate()
	if err == nil {
		t.Fatal("Validate() expected error, got nil")
	}
	if _, ok := err.(*InvalidLevelError); !ok {
		t.Errorf("Validate() error type = %T, want *InvalidLevelError (level checked first)", err)
	}
}

func TestDefaultReadOptionsAllowStaleFalse(t *testing.T) {
	opts := DefaultReadOptions()
	if opts.AllowStale {
		t.Error("DefaultReadOptions().AllowStale = true, want false")
	}
}

func TestReadOptionsAllowStaleWithEventual(t *testing.T) {
	opts := ReadOptions{
		Consistency: Eventual,
		Timeout:     5000,
		AllowStale:  true,
	}
	if err := opts.Validate(); err != nil {
		t.Errorf("Validate() returned unexpected error for Eventual+AllowStale: %v", err)
	}
	if !opts.AllowStale {
		t.Error("AllowStale should be true")
	}
}

func TestReadOptionsAllowStaleIgnoredForStrong(t *testing.T) {
	opts := ReadOptions{
		Consistency: Strong,
		Timeout:     5000,
		AllowStale:  true,
	}
	if err := opts.Validate(); err != nil {
		t.Errorf("Validate() returned unexpected error: %v", err)
	}
}
