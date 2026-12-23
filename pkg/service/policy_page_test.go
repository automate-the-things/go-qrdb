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

package service

import (
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// policyNames returns the names of a page's policies in page order.
func policyNames(page *PolicyPage) []string {
	names := make([]string, 0, len(page.Policies))
	for _, p := range page.Policies {
		names = append(names, p.Metadata.Name)
	}
	return names
}

// TestPolicyService_ListPageBoundaries walks the listing at every page size
// around the number of policies: each policy comes back once, in name
// order, every page carries the total, and only the last has no token.
func TestPolicyService_ListPageBoundaries(t *testing.T) {
	svc, _ := newTestPolicyService(t)
	ctx := policyCtx(policyTestTenant)
	mustCreatePolicies(t, svc, ctx, "d", "a", "c", "b")
	cases := []struct {
		size  int
		pages [][]string
	}{
		{1, [][]string{{"a"}, {"b"}, {"c"}, {"d"}}},
		{2, [][]string{{"a", "b"}, {"c", "d"}}},
		{3, [][]string{{"a", "b", "c"}, {"d"}}},
		{4, [][]string{{"a", "b", "c", "d"}}},
		{5, [][]string{{"a", "b", "c", "d"}}},
	}
	for _, tc := range cases {
		token := ""
		for i, want := range tc.pages {
			page, err := svc.ListPolicies(ctx, "", token, tc.size)
			if err != nil {
				t.Fatalf("size %d page %d: %v", tc.size, i, err)
			}
			if got := policyNames(page); !slices.Equal(got, want) || page.Total != 4 {
				t.Fatalf("size %d page %d = %v of %d, want %v of 4", tc.size, i, got, page.Total, want)
			}
			if last := i == len(tc.pages)-1; last != (page.NextPageToken == "") {
				t.Fatalf("size %d page %d: token %q, last page %v", tc.size, i, page.NextPageToken, last)
			}
			token = page.NextPageToken
		}
	}
}

// TestPolicyService_ListResumesAfterADeletedName pins that a token names a
// place in the order, not a record: the policy it was taken from may go.
func TestPolicyService_ListResumesAfterADeletedName(t *testing.T) {
	svc, _ := newTestPolicyService(t)
	ctx := policyCtx(policyTestTenant)
	mustCreatePolicies(t, svc, ctx, "a", "b", "c")
	first, err := svc.ListPolicies(ctx, "", "", 2)
	if err != nil {
		t.Fatalf("ListPolicies: %v", err)
	}
	if err := svc.DeletePolicy(ctx, "", "b"); err != nil {
		t.Fatalf("DeletePolicy: %v", err)
	}
	rest, err := svc.ListPolicies(ctx, "", first.NextPageToken, 2)
	if err != nil || !slices.Equal(policyNames(rest), []string{"c"}) || rest.Total != 2 {
		t.Fatalf("page after the delete = %+v, %v; want c of 2", rest, err)
	}
}

// TestPolicyService_ListPageSizes pins the default and the maximum.
func TestPolicyService_ListPageSizes(t *testing.T) {
	for size, want := range map[int]int{0: DefaultPolicyPageSize, 1: 1, MaxPolicyPageSize: MaxPolicyPageSize, MaxPolicyPageSize + 1: MaxPolicyPageSize} {
		if got, err := policyPageSize(size); err != nil || got != want {
			t.Errorf("policyPageSize(%d) = %d, %v; want %d", size, got, err, want)
		}
	}
}

// TestPolicyService_ListRefusesBadPageRequests holds a negative size, a
// token that is not one, and another tenant's token to the typed refusal.
func TestPolicyService_ListRefusesBadPageRequests(t *testing.T) {
	stores := policyStores{"acme": kvstoretest.NewGuardedMemoryStore(), "globex": kvstoretest.NewGuardedMemoryStore()}
	svc, err := NewPolicyService(stores)
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	mustCreatePolicies(t, svc, policyCtx("globex"), "a", "b")
	foreign, err := svc.ListPolicies(policyCtx("globex"), "", "", 1)
	if err != nil || foreign.NextPageToken == "" {
		t.Fatalf("globex page = %+v, %v; want a token", foreign, err)
	}
	cases := []struct {
		name, token, field string
		size               int
	}{
		{"negative size", "", "page_size", -1},
		{"not base64", "%%", "page_token", 1},
		{"no tenant", base64.RawURLEncoding.EncodeToString([]byte("a")), "page_token", 1},
		{"no name", base64.RawURLEncoding.EncodeToString([]byte("acme/")), "page_token", 1},
		{"another tenant", foreign.NextPageToken, "page_token", 1},
	}
	for _, tc := range cases {
		_, err := svc.ListPolicies(policyCtx("acme"), "", tc.token, tc.size)
		var invalid *tenant.InvalidPageRequestError
		if !errors.As(err, &invalid) || invalid.Field != tc.field {
			t.Errorf("%s: %v, want *tenant.InvalidPageRequestError for %s", tc.name, err, tc.field)
		}
	}
}

// reversedStore scans its records last first: a KVStore promises no order.
type reversedStore struct {
	*kvstoretest.GuardedMemoryStore
}

func (s reversedStore) Scan(ctx context.Context, prefix string, fn func(string, []byte) error) error {
	var keys []string
	records := map[string][]byte{}
	if err := s.GuardedMemoryStore.Scan(ctx, prefix, func(key string, value []byte) error {
		keys = append(keys, key)
		records[key] = slices.Clone(value)
		return nil
	}); err != nil {
		return err
	}
	slices.Sort(keys)
	slices.Reverse(keys)
	for _, key := range keys {
		if err := fn(key, records[key]); err != nil {
			return err
		}
	}
	return nil
}

func TestPolicyService_ListPagesAnUnorderedStore(t *testing.T) {
	svc, err := NewPolicyService(policyStores{policyTestTenant: reversedStore{kvstoretest.NewGuardedMemoryStore()}})
	if err != nil {
		t.Fatalf("NewPolicyService: %v", err)
	}
	ctx := policyCtx(policyTestTenant)
	mustCreatePolicies(t, svc, ctx, "a", "b", "c", "d", "e")
	var got []string
	for token := ""; ; {
		page, err := svc.ListPolicies(ctx, "", token, 2)
		if err != nil {
			t.Fatalf("ListPolicies: %v", err)
		}
		got = append(got, policyNames(page)...)
		if token = page.NextPageToken; token == "" || len(got) > 5 {
			break
		}
	}
	if !slices.Equal(got, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("pages = %v, want a to e once each", got)
	}
}
