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

package principalwire

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/serviceprincipal"
)

func record() *serviceprincipal.ServicePrincipal {
	return &serviceprincipal.ServicePrincipal{
		ID: "id-1", TenantID: "acme", Kind: serviceprincipal.KindService, Name: "billing",
		State:     serviceprincipal.StateDisabled,
		CreatedAt: time.Date(2026, 12, 26, 1, 2, 3, 4, time.UTC),
		UpdatedAt: time.Date(2026, 12, 26, 5, 6, 7, 8, time.UTC),
		Credentials: []serviceprincipal.Credential{
			{ID: "c-1", Kind: serviceprincipal.CredentialCertificate, Name: "billing-1", Issuer: "a1", CreatedAt: time.Date(2026, 12, 26, 2, 0, 0, 1, time.UTC)},
			{ID: "c-2", Kind: serviceprincipal.CredentialClient, SecretRef: "ref", CreatedAt: time.Date(2026, 12, 26, 3, 0, 0, 1, time.UTC)},
		},
		RoleIDs: []string{"r-1", "r-2"},
		Management: &serviceprincipal.Management{
			Creator:    serviceprincipal.Creator{Kind: serviceprincipal.CreatorUser, TenantID: "acme", ID: "7"},
			Transports: []string{"grpc", "rest"},
		},
	}
}

func TestRecordRoundTrip(t *testing.T) {
	got, err := FromProto(ToProto(record()))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, record()) {
		t.Fatalf("round trip = %+v, want %+v", got, record())
	}
	plain := record()
	plain.RoleIDs, plain.Management = nil, nil
	if got, err := FromProto(ToProto(plain)); err != nil || !reflect.DeepEqual(got, plain) {
		t.Fatalf("round trip of a record that is not managed = %+v, %v", got, err)
	}
	if ToProto(nil) != nil {
		t.Fatal("ToProto(nil) is not nil")
	}
	if p, err := FromProto(nil); p != nil || err != nil {
		t.Fatalf("FromProto(nil) = %v, %v", p, err)
	}
}

func TestClientCredentialRoundTrip(t *testing.T) {
	made := &serviceprincipal.ClientCredential{ServicePrincipal: record(), CredentialID: "c-2", ClientID: "client", Secret: "s"}
	got, err := ClientCredentialFromProto(ClientCredentialToProto(made))
	if err != nil || !reflect.DeepEqual(got, made) {
		t.Fatalf("round trip = %+v, %v, want %+v", got, err, made)
	}
}

func TestRequestsRoundTrip(t *testing.T) {
	create := &serviceprincipal.CreateRequest{TenantID: "acme", Name: "billing", Managed: true, Transports: []string{"grpc"}}
	if got := CreateFromProto(CreateToProto(create)); !reflect.DeepEqual(got, create) {
		t.Fatalf("create = %+v", got)
	}
	bind := &serviceprincipal.BindCertificateRequest{ID: "id-1", Name: "billing-1", Issuer: "a1"}
	if got := BindFromProto(BindToProto(bind)); !reflect.DeepEqual(got, bind) {
		t.Fatalf("bind = %+v", got)
	}
	list := &serviceprincipal.ListRequest{TenantID: "acme", Page: 2, PageSize: 7}
	if got := ListFromProto(ListToProto(list)); !reflect.DeepEqual(got, list) {
		t.Fatalf("list = %+v", got)
	}
	// A page past the wire's range stays past the last page, and never wraps
	// to one that exists.
	if got := ListToProto(&serviceprincipal.ListRequest{Page: math.MaxInt32 + 2}).GetPage(); got != math.MaxInt32 {
		t.Fatalf("page = %d, want %d", got, math.MaxInt32)
	}
}

func TestPageRoundTrip(t *testing.T) {
	page := &serviceprincipal.ListResponse{ServicePrincipals: []*serviceprincipal.ServicePrincipal{record()}, Total: 3, HasMore: true}
	got, err := PageFromProto(PageToProto(page))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, page) {
		t.Fatalf("page = %+v, want %+v", got, page)
	}
	empty, err := PageFromProto(&pb.ListServicePrincipalsResponse{})
	if err != nil || empty.ServicePrincipals == nil {
		t.Fatalf("empty page = %+v, %v, want a non-nil slice", empty, err)
	}
}

func TestBadTimestampIsRefused(t *testing.T) {
	for _, field := range []string{"created_at", "updated_at", "credentials.created_at"} {
		m := ToProto(record())
		switch field {
		case "created_at":
			m.CreatedAt = "yesterday"
		case "updated_at":
			m.UpdatedAt = ""
		default:
			m.Credentials[1].CreatedAt = "tomorrow"
		}
		_, err := FromProto(m)
		var bad *TimestampError
		if !errors.As(err, &bad) || bad.Field != field || bad.Unwrap() == nil || bad.Error() == "" {
			t.Fatalf("%s: %v, want a TimestampError naming it", field, err)
		}
		if _, err := PageFromProto(&pb.ListServicePrincipalsResponse{ServicePrincipals: []*pb.ServicePrincipal{m}}); !errors.As(err, &bad) {
			t.Fatalf("page with bad %s: %v", field, err)
		}
		if _, err := ClientCredentialFromProto(&pb.ServicePrincipalClientCredential{ServicePrincipal: m}); !errors.As(err, &bad) {
			t.Fatalf("client credential with bad %s: %v", field, err)
		}
	}
}
