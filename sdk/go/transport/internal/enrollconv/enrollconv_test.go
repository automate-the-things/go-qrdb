// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package enrollconv

import (
	"slices"
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestEnrolledCert(t *testing.T) {
	notAfter := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	in := &pb.EnrolledCertResponse{
		UserId:     7,
		Username:   "alice",
		TenantId:   "acme",
		CertPem:    "cert-pem",
		Serial:     "abc123",
		Thumbprint: "thumb-1",
		NotAfter:   notAfter.Format(time.RFC3339),
	}
	got := EnrolledCert(in)
	want := &transport.EnrolledCert{
		UserID:     7,
		Username:   "alice",
		TenantID:   "acme",
		CertPEM:    "cert-pem",
		Serial:     "abc123",
		Thumbprint: "thumb-1",
		NotAfter:   notAfter,
	}
	if *got != *want {
		t.Errorf("EnrolledCert() = %+v, want %+v", got, want)
	}
}

func TestEnrolledCert_BringYourOwn_SerialEmpty(t *testing.T) {
	// A bring-your-own certificate carries no serial: the cluster did not
	// issue it. The conversion must not synthesize one.
	got := EnrolledCert(&pb.EnrolledCertResponse{Username: "alice", Thumbprint: "thumb-byoc"})
	if got.Serial != "" {
		t.Errorf("Serial = %q, want empty", got.Serial)
	}
	if got.Thumbprint != "thumb-byoc" {
		t.Errorf("Thumbprint = %q, want thumb-byoc", got.Thumbprint)
	}
}

func TestIssueDelegationRequest(t *testing.T) {
	got := IssueDelegationRequest(&transport.IssueDelegationRequest{
		Principal: "billing", Scope: []string{"kv:get", "kv:put"}, CSRPEM: "csr-pem", TTL: "30m",
	})
	if got.GetPrincipal() != "billing" || !slices.Equal(got.GetScope(), []string{"kv:get", "kv:put"}) ||
		got.GetCsrPem() != "csr-pem" || got.GetTtl() != "30m" {
		t.Errorf("IssueDelegationRequest() = %+v", got)
	}
	if empty := IssueDelegationRequest(&transport.IssueDelegationRequest{}); empty.GetTtl() != "" || len(empty.GetScope()) != 0 {
		t.Errorf("IssueDelegationRequest(empty) = %+v, want every field empty", empty)
	}
}

func TestIssuedDelegation(t *testing.T) {
	notAfter := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	got := IssuedDelegation(&pb.IssuedDelegationResponse{
		TenantId: "acme", Principal: "billing", Scope: []string{"kv:get"},
		CertPem: "cert-pem", Serial: "abc", NotAfter: notAfter.Format(time.RFC3339),
	})
	if got.TenantID != "acme" || got.Principal != "billing" || !slices.Equal(got.Scope, []string{"kv:get"}) ||
		got.CertPEM != "cert-pem" || got.Serial != "abc" || !got.NotAfter.Equal(notAfter) {
		t.Errorf("IssuedDelegation() = %+v", got)
	}
	if nilResp := IssuedDelegation(nil); nilResp.Principal != "" || !nilResp.NotAfter.IsZero() {
		t.Errorf("IssuedDelegation(nil) = %+v, want the zero value", nilResp)
	}
}

func TestAdminCredential(t *testing.T) {
	in := &pb.TenantAdminCredential{
		UserId:            42,
		Username:          "admin",
		CertPem:           "admin-cert-pem",
		Serial:            "ser-1",
		Thumbprint:        "thumb-admin",
		AwaitsBarrierInit: true,
	}
	got := AdminCredential(in)
	want := transport.TenantAdminCredential{
		UserID:            42,
		Username:          "admin",
		CertPEM:           "admin-cert-pem",
		Serial:            "ser-1",
		Thumbprint:        "thumb-admin",
		AwaitsBarrierInit: true,
	}
	if got != want {
		t.Errorf("AdminCredential() = %+v, want %+v", got, want)
	}
}

// TestAdminCredential_Nil: a nil *pb.TenantAdminCredential converts to the
// zero value rather than panicking -- a generated proto getter on a nil
// receiver returns the zero value for every field, which this conversion
// relies on.
func TestAdminCredential_Nil(t *testing.T) {
	got := AdminCredential(nil)
	if got != (transport.TenantAdminCredential{}) {
		t.Errorf("AdminCredential(nil) = %+v, want the zero value", got)
	}
}

func TestAdminCredential_AwaitsBarrierInit_UserIDZero(t *testing.T) {
	// UserID is zero while AwaitsBarrierInit: the admin's account is created
	// only when the admin initializes the tenant's own barrier.
	got := AdminCredential(&pb.TenantAdminCredential{
		Username:          "admin",
		AwaitsBarrierInit: true,
	})
	if got.UserID != 0 {
		t.Errorf("UserID = %d, want 0", got.UserID)
	}
	if !got.AwaitsBarrierInit {
		t.Error("AwaitsBarrierInit = false, want true")
	}
}

func TestTrustAnchors_Empty(t *testing.T) {
	got := TrustAnchors(&pb.TrustAnchorListResponse{})
	if got == nil {
		t.Fatal("TrustAnchors() returned nil, want a non-nil empty list")
	}
	if len(got.Anchors) != 0 {
		t.Errorf("Anchors = %+v, want empty", got.Anchors)
	}
}

func TestTrustAnchors_Multiple(t *testing.T) {
	notBefore := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	notAfter := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	addedAt := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	in := &pb.TrustAnchorListResponse{
		Anchors: []*pb.TrustAnchor{
			{
				Fingerprint: "fp1",
				Subject:     "CN=ca1",
				NotBefore:   notBefore.Format(time.RFC3339),
				NotAfter:    notAfter.Format(time.RFC3339),
				CertPem:     "ca1-pem",
				AddedAt:     addedAt.Format(time.RFC3339),
			},
			{
				Fingerprint: "fp2",
				Subject:     "CN=ca2",
				// No AddedAt: an anchor store that does not record it.
			},
		},
	}
	got := TrustAnchors(in)
	if len(got.Anchors) != 2 {
		t.Fatalf("got %d anchors, want 2", len(got.Anchors))
	}
	a0 := got.Anchors[0]
	if a0.Fingerprint != "fp1" || a0.Subject != "CN=ca1" || a0.CertPEM != "ca1-pem" {
		t.Errorf("anchor[0] = %+v", a0)
	}
	if !a0.NotBefore.Equal(notBefore) || !a0.NotAfter.Equal(notAfter) || !a0.AddedAt.Equal(addedAt) {
		t.Errorf("anchor[0] times = %+v", a0)
	}
	a1 := got.Anchors[1]
	if a1.Fingerprint != "fp2" {
		t.Errorf("anchor[1].Fingerprint = %q, want fp2", a1.Fingerprint)
	}
	if !a1.AddedAt.IsZero() {
		t.Errorf("anchor[1].AddedAt = %v, want zero", a1.AddedAt)
	}
}

func TestTenantCreateRequest(t *testing.T) {
	req := &transport.CreateTenantRequest{
		ID:                "t1",
		Name:              "Tenant One",
		IsolationType:     transport.TenantIsolationBarrier,
		BarrierAutoUnseal: true,
		VolumePool:        "fast",
		AdminUsername:     "admin",
		AdminCSRPEM:       "csr-pem",
		AdminCertPEM:      "cert-pem",
		AdminChainPEM:     "chain-pem",
		TrustAnchorsPEM:   "anchors-pem",
	}
	got := TenantCreateRequest(req)
	want := &pb.TenantCreateRequest{
		Id:                "t1",
		Name:              "Tenant One",
		IsolationType:     "barrier",
		BarrierAutoUnseal: true,
		VolumePool:        "fast",
		AdminUsername:     "admin",
		AdminCsrPem:       "csr-pem",
		AdminCertPem:      "cert-pem",
		AdminChainPem:     "chain-pem",
		TrustAnchorsPem:   "anchors-pem",
	}
	if got.GetId() != want.GetId() || got.GetName() != want.GetName() ||
		got.GetIsolationType() != want.GetIsolationType() ||
		got.GetBarrierAutoUnseal() != want.GetBarrierAutoUnseal() ||
		got.GetVolumePool() != want.GetVolumePool() ||
		got.GetAdminUsername() != want.GetAdminUsername() ||
		got.GetAdminCsrPem() != want.GetAdminCsrPem() ||
		got.GetAdminCertPem() != want.GetAdminCertPem() ||
		got.GetAdminChainPem() != want.GetAdminChainPem() ||
		got.GetTrustAnchorsPem() != want.GetTrustAnchorsPem() {
		t.Errorf("TenantCreateRequest() = %+v, want %+v", got, want)
	}
}

func TestTenantCreateRequest_SOFields(t *testing.T) {
	got := TenantCreateRequest(&transport.CreateTenantRequest{
		ID: "t1", AdminUsername: "admin", AdminCSRPEM: "admin-csr",
		SOUsername: "so", SOCSRPEM: "so-csr", SOCertPEM: "so-cert", SOChainPEM: "so-chain", SOPin: transport.Secret("so-pin"),
	})
	if got.GetSoUsername() != "so" || got.GetSoCsrPem() != "so-csr" || got.GetSoCertPem() != "so-cert" ||
		got.GetSoChainPem() != "so-chain" || got.GetSoPin() != "so-pin" {
		t.Errorf("TenantCreateRequest() SO fields = %+v, want so, so-csr, so-cert, so-chain, so-pin", got)
	}
}

func TestTenantCreateRequest_NoSO(t *testing.T) {
	got := TenantCreateRequest(&transport.CreateTenantRequest{ID: "t1", AdminUsername: "admin"})
	if got.GetSoUsername() != "" || got.GetSoCsrPem() != "" || got.GetSoCertPem() != "" ||
		got.GetSoChainPem() != "" || got.GetSoPin() != "" {
		t.Errorf("TenantCreateRequest() without an SO = %+v, want no SO fields", got)
	}
}

func TestSOCredential(t *testing.T) {
	got := SOCredential(&pb.TenantAdminCredential{UserId: 7, Username: "so", CertPem: "cert", Thumbprint: "tp"})
	if got == nil || got.UserID != 7 || got.Username != "so" || got.CertPEM != "cert" || got.Thumbprint != "tp" {
		t.Errorf("SOCredential() = %+v, want so's credential", got)
	}
}

func TestSOCredential_Nil(t *testing.T) {
	if got := SOCredential(nil); got != nil {
		t.Errorf("SOCredential(nil) = %+v, want nil: a tenant created without an SO answers none", got)
	}
}

func TestTenantCreateRequest_EmptyFields(t *testing.T) {
	got := TenantCreateRequest(&transport.CreateTenantRequest{ID: "t2", Name: "Tenant Two"})
	if got.GetId() != "t2" || got.GetName() != "Tenant Two" {
		t.Errorf("TenantCreateRequest() = %+v", got)
	}
	if got.GetAdminUsername() != "" || got.GetAdminCsrPem() != "" || got.GetAdminCertPem() != "" ||
		got.GetAdminChainPem() != "" || got.GetTrustAnchorsPem() != "" || got.GetIsolationType() != "" ||
		got.GetBarrierAutoUnseal() || got.GetVolumePool() != "" {
		t.Errorf("TenantCreateRequest() with empty fields = %+v, want every optional field empty", got)
	}
}

func TestParseTime(t *testing.T) {
	ts := time.Date(2026, 3, 4, 5, 6, 7, 0, time.UTC)
	tests := []struct {
		name string
		in   string
		want time.Time
	}{
		{"empty", "", time.Time{}},
		{"malformed", "not-a-time", time.Time{}},
		{"valid", ts.Format(time.RFC3339), ts},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := parseTime(tc.in); !got.Equal(tc.want) {
				t.Errorf("parseTime(%q) = %v, want %v", tc.in, got, tc.want)
			}
			// And through its public callers, so the helper is proven wired
			// in, not just correct in isolation.
			got := EnrolledCert(&pb.EnrolledCertResponse{NotAfter: tc.in})
			if !got.NotAfter.Equal(tc.want) {
				t.Errorf("parseTime(%q) via EnrolledCert = %v, want %v", tc.in, got.NotAfter, tc.want)
			}
		})
	}
}


func TestTenantImportRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *transport.TenantImportRequest
		want *pb.BackupImportTenantRequest
	}{
		{name: "nil", req: nil, want: &pb.BackupImportTenantRequest{}},
		{name: "empty", req: &transport.TenantImportRequest{}, want: &pb.BackupImportTenantRequest{}},
		{
			name: "every field",
			req: &transport.TenantImportRequest{
				Bundle: []byte("bundle"), Isolation: "raft", DecryptionKeyRef: "key-ref",
				BarrierAutoUnseal: true, VolumePool: "pool",
				AdminUsername: "admin", AdminCSRPEM: "csr", AdminCertPEM: "cert",
				AdminChainPEM: "chain", TrustAnchorsPEM: "anchors",
			},
			want: &pb.BackupImportTenantRequest{
				Bundle: []byte("bundle"), Isolation: "raft", DecryptionKeyRef: "key-ref",
				BarrierAutoUnseal: true, VolumePool: "pool",
				AdminUsername: "admin", AdminCsrPem: "csr", AdminCertPem: "cert",
				AdminChainPem: "chain", TrustAnchorsPem: "anchors",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := TenantImportRequest(tt.req)
			if got == nil {
				t.Fatal("TenantImportRequest() = nil, want a request")
			}
			if string(got.GetBundle()) != string(tt.want.GetBundle()) ||
				got.GetIsolation() != tt.want.GetIsolation() ||
				got.GetDecryptionKeyRef() != tt.want.GetDecryptionKeyRef() ||
				got.GetBarrierAutoUnseal() != tt.want.GetBarrierAutoUnseal() ||
				got.GetVolumePool() != tt.want.GetVolumePool() ||
				got.GetAdminUsername() != tt.want.GetAdminUsername() ||
				got.GetAdminCsrPem() != tt.want.GetAdminCsrPem() ||
				got.GetAdminCertPem() != tt.want.GetAdminCertPem() ||
				got.GetAdminChainPem() != tt.want.GetAdminChainPem() ||
				got.GetTrustAnchorsPem() != tt.want.GetTrustAnchorsPem() {
				t.Errorf("TenantImportRequest() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestTenantImportResult(t *testing.T) {
	got := TenantImportResult(&pb.BackupImportTenantResponse{
		BundleId: "b1", TenantId: "t1", Isolation: "volume", Databases: []string{"d1", "d2"},
		Admin: &pb.TenantAdminCredential{UserId: 3, Username: "admin", CertPem: "cert", Thumbprint: "tp"},
	})
	if got == nil || got.BundleID != "b1" || got.TenantID != "t1" || got.Isolation != "volume" ||
		!slices.Equal(got.Databases, []string{"d1", "d2"}) {
		t.Fatalf("TenantImportResult() = %+v, want b1, t1, volume, [d1 d2]", got)
	}
	if got.Admin == nil || got.Admin.UserID != 3 || got.Admin.Username != "admin" ||
		got.Admin.CertPEM != "cert" || got.Admin.Thumbprint != "tp" {
		t.Errorf("TenantImportResult().Admin = %+v, want admin's credential", got.Admin)
	}
}

func TestTenantImportResult_Nil(t *testing.T) {
	got := TenantImportResult(nil)
	if got == nil {
		t.Fatal("TenantImportResult(nil) = nil, want an empty result")
	}
	if got.BundleID != "" || got.TenantID != "" || got.Isolation != "" || len(got.Databases) != 0 || got.Admin != nil {
		t.Errorf("TenantImportResult(nil) = %+v, want an empty result", got)
	}
}
