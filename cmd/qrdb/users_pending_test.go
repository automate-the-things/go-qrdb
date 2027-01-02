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

//go:build !integration

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

func TestUsersCreate_PendingTTL(t *testing.T) {
	var got *user.CreateUserRequest
	svc := &mockUserService{createFn: func(_ context.Context, req *user.CreateUserRequest) (*user.User, error) {
		got = req
		exp := time.Date(2026, 11, 14, 10, 15, 0, 0, time.UTC)
		return &user.User{ID: 7, Username: req.Username, TenantID: req.TenantID,
			Lifecycle: user.LifecyclePending, PendingExpiresAt: &exp,
			CreatedAt: time.Now(), UpdatedAt: time.Now()}, nil
	}}
	if _, err := executeUsersCmd(t, svc, nil, "create", "--username", "pam",
		"--email", "pam@example.com", "--pending", "--pending-ttl", "15m"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if got == nil || !got.Pending || got.PendingTTL != 15*time.Minute {
		t.Fatalf("service saw %+v; want pending with a 15m TTL", got)
	}

	got = nil
	if _, err := executeUsersCmd(t, svc, nil, "create", "--username", "pat",
		"--email", "pat@example.com", "--pending"); err != nil {
		t.Fatalf("create pending without TTL: %v", err)
	}
	if got == nil || !got.Pending || got.PendingTTL != 0 {
		t.Fatalf("service saw %+v; want pending with no TTL", got)
	}
}

func TestUsersCreate_PendingTTLRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"ttl without pending", []string{"--pending-ttl", "15m"}, "requires --pending"},
		{"negative ttl", []string{"--pending", "--pending-ttl", "-1m"}, "must not be negative"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			called := false
			svc := &mockUserService{createFn: func(context.Context, *user.CreateUserRequest) (*user.User, error) {
				called = true
				return nil, nil
			}}
			args := append([]string{"create", "--username", "pam", "--email", "pam@example.com"}, tc.args...)
			_, err := executeUsersCmd(t, svc, nil, args...)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v; want %q", err, tc.want)
			}
			if called {
				t.Fatal("the service was called for a refused create")
			}
		})
	}
}
