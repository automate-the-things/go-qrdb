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

//go:build qrdb_etcd && !integration

package etcd

import (
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

func TestValidateConfig(t *testing.T) {
	tests := []struct {
		name      string
		cfg       *database.EtcdConfig
		wantErr   bool
		errTarget any
	}{
		{
			name:      "NilConfig",
			cfg:       nil,
			wantErr:   true,
			errTarget: &InvalidRequestError{},
		},
		{
			name: "EnabledWithListenAddr",
			cfg: &database.EtcdConfig{
				Enabled:    true,
				ListenAddr: "127.0.0.1:2379",
			},
			wantErr: false,
		},
		{
			name: "DisabledNoAddr",
			cfg: &database.EtcdConfig{
				Enabled: false,
			},
			wantErr: false,
		},
		{
			name: "EnabledMissingListenAddr",
			cfg: &database.EtcdConfig{
				Enabled:    true,
				ListenAddr: "",
			},
			wantErr:   true,
			errTarget: &database.EtcdListenAddrRequiredError{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateConfig(tc.cfg)
			if tc.wantErr {
				if err == nil {
					t.Fatal("expected error, got nil")
				}
				if tc.errTarget != nil {
					switch target := tc.errTarget.(type) {
					case *InvalidRequestError:
						var got *InvalidRequestError
						if !errors.As(err, &got) {
							t.Errorf("expected *InvalidRequestError, got %T: %v", err, err)
						}
					case *database.EtcdListenAddrRequiredError:
						_ = target
						var got *database.EtcdListenAddrRequiredError
						if !errors.As(err, &got) {
							t.Errorf("expected *EtcdListenAddrRequiredError, got %T: %v", err, err)
						}
					}
				}
			} else {
				if err != nil {
					t.Errorf("unexpected error: %v", err)
				}
			}
		})
	}
}

func TestValidateConfig_NilReturnsInvalidRequestDetail(t *testing.T) {
	err := ValidateConfig(nil)
	if err == nil {
		t.Fatal("expected error for nil config")
	}
	var target *InvalidRequestError
	if !errors.As(err, &target) {
		t.Fatalf("expected *InvalidRequestError, got %T", err)
	}
	if target.Detail != "etcd config is nil" {
		t.Errorf("Detail = %q, want %q", target.Detail, "etcd config is nil")
	}
}

func TestValidateConfig_EnabledWithWhitespaceAddr(t *testing.T) {
	cfg := &database.EtcdConfig{
		Enabled:    true,
		ListenAddr: "   ",
	}
	err := ValidateConfig(cfg)
	if err == nil {
		t.Fatal("expected error for whitespace-only listen addr")
	}
	var target *database.EtcdListenAddrRequiredError
	if !errors.As(err, &target) {
		t.Errorf("expected *EtcdListenAddrRequiredError, got %T: %v", err, err)
	}
}
