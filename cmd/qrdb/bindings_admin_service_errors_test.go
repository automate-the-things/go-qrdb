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
	"testing"
)

// TestAdminBinding_Health_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Health_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Health()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Status_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Status_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Status()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Peers_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Peers_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Peers()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_Capabilities_ServiceError_ReturnsNilResponse verifies nil
// response is returned alongside the error.
func TestAdminBinding_Capabilities_ServiceError_ReturnsNilResponse(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	resp, err := b.Capabilities()
	if err == nil {
		t.Fatal("expected error")
	}
	if resp != nil {
		t.Fatal("expected nil response on service error")
	}
}

// TestAdminBinding_AddMember_ServiceError exercises the service error path
// in AdminBinding.AddMember.
func TestAdminBinding_AddMember_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.AddMember(1, 2, "127.0.0.1:8080")
	if err == nil {
		t.Fatal("expected error when admin service AddMember fails")
	}
}

// TestAdminBinding_RemoveMember_ServiceError exercises the service error path
// in AdminBinding.RemoveMember.
func TestAdminBinding_RemoveMember_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.RemoveMember(1, 2)
	if err == nil {
		t.Fatal("expected error when admin service RemoveMember fails")
	}
}

// TestAdminBinding_RequestSnapshot_ServiceError exercises the service error
// path in AdminBinding.RequestSnapshot.
func TestAdminBinding_RequestSnapshot_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.RequestSnapshot(1)
	if err == nil {
		t.Fatal("expected error when admin service RequestSnapshot fails")
	}
}

// TestAdminBinding_Drain_ServiceError exercises the service error path
// in AdminBinding.Drain.
func TestAdminBinding_Drain_ServiceError(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), &errorAdminService{})
	b := NewAdminBinding(testLogger(t), conn)

	err := b.Drain()
	if err == nil {
		t.Fatal("expected error when admin service Drain fails")
	}
}
