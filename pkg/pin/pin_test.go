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

package pin

import (
	"errors"
	"testing"
	"time"
)

func TestDefaultLockoutConfig_Defaults(t *testing.T) {
	cfg := DefaultLockoutConfig()
	if cfg.MaxAttempts != 5 {
		t.Fatalf("MaxAttempts = %d, want 5", cfg.MaxAttempts)
	}
	if cfg.LockoutDuration != 5*time.Minute {
		t.Fatalf("LockoutDuration = %v, want 5m", cfg.LockoutDuration)
	}
	if !cfg.Backoff {
		t.Fatal("Backoff = false, want true")
	}
}

func TestValidatePINLength_AcceptsMinimum(t *testing.T) {
	if err := validatePINLength([]byte("123456")); err != nil {
		t.Fatalf("validatePINLength(6): %v", err)
	}
}

func TestValidatePINLength_AcceptsLonger(t *testing.T) {
	if err := validatePINLength([]byte("very-long-pin")); err != nil {
		t.Fatalf("validatePINLength(long): %v", err)
	}
}

func TestValidatePINLength_RejectsTooShort(t *testing.T) {
	if err := validatePINLength([]byte("12345")); !errors.Is(err, ErrPINTooShort) {
		t.Fatalf("err = %v, want ErrPINTooShort", err)
	}
}

func TestValidatePINLength_RejectsEmpty(t *testing.T) {
	if err := validatePINLength([]byte("")); !errors.Is(err, ErrPINTooShort) {
		t.Fatalf("err = %v, want ErrPINTooShort", err)
	}
}
