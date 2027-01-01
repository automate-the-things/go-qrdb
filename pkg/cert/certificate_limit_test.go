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

package cert

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// limitedTenant is the tenant whose certificate limit these tests set.
const limitedTenant = "acme"

// newLimitTenants is a tenant service whose tenants have at most limit
// certificates unless one is given a limit of its own.
func newLimitTenants(t *testing.T, limit int64) *tenant.TenantService {
	t.Helper()
	registry, _, _ := sealtest.PooledRegistry(t, sealtest.UnsealedBarrier(t))
	svc, err := tenant.NewTenantService(seal.NewMemoryBackend(), registry, slog.New(slog.DiscardHandler),
		tenant.WithDefaultQuotas(&quota.Quotas{MaxCertificates: &limit}))
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	return svc
}

// limitedStores is the resolver a node gives its certificate provider: the
// tenants' stores, and beside them their limits.
type limitedStores struct {
	*homeRoutingResolver
	*tenant.TenantService
	*quota.Registry
}

// holdToLimits gives p the limits of tenants and the counts of dimensions. The
// stores stay where p has them.
func holdToLimits(p *DefaultCertProvider, tenants *tenant.TenantService, dimensions *quota.Registry) {
	stores := &homeRoutingResolver{}
	if r := p.routing.Load(); r != nil {
		stores = r.resolver.(*homeRoutingResolver)
	}
	p.SetStoreResolver(&limitedStores{stores, tenants, dimensions})
}

// limitCertificates binds p to a tenant service in which tenantID exists and
// has at most limit certificates, and returns the registry the layers count in.
func limitCertificates(t *testing.T, tenantID string, limit int64, providers ...*DefaultCertProvider) *quota.Registry {
	t.Helper()
	tenants := newLimitTenants(t, limit)
	// The first administrator has no certificate here.
	admin := tenant.FirstAdminBinderFunc(func(context.Context, *tenant.TenantInfo) error { return nil })
	if _, err := tenants.CreateTenant(context.Background(), tenantID, "Limited", tenant.IsolationPrefix, tenant.WithFirstAdmin(admin)); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	dimensions := quota.NewRegistry(false)
	for _, p := range providers {
		holdToLimits(p, tenants, dimensions)
	}
	return dimensions
}

// tryIssue issues a certificate of one hour to a user of the tenant.
func tryIssue(ctx context.Context, p *DefaultCertProvider, tenantID string) error {
	_, err := generateForTest(ctx, p, &testRequest{Username: "alice", TenantID: tenantID, TTL: time.Hour})
	return err
}

// wantExceeded fails the test unless err is the certificate limit's refusal
// with these numbers.
func wantExceeded(t *testing.T, err error, tenantID string, current, limit int64) {
	t.Helper()
	var exceeded *quota.ExceededError
	if !errors.As(err, &exceeded) {
		t.Fatalf("issue: err = %v; want *quota.ExceededError", err)
	}
	want := quota.ExceededError{TenantID: tenantID, Resource: quota.ResourceCertificates, Current: current, Limit: limit}
	if *exceeded != want {
		t.Errorf("refusal = %+v; want %+v", *exceeded, want)
	}
}

// snapshot copies what the store holds.
func snapshot(m *mockKVStore) map[string]string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make(map[string]string, len(m.data))
	for k, v := range m.data {
		out[k] = string(v)
	}
	return out
}

// issuedRecords counts the tenant's certificate records in the store.
func issuedRecords(m *mockKVStore, tenantID string) int {
	n := 0
	for key := range snapshot(m) {
		if strings.HasPrefix(key, prefixCerts+tenantID+"/") {
			n++
		}
	}
	return n
}

func TestIssueClientCert_AtTheLimitRefusedWritesNothing(t *testing.T) {
	ctx := context.Background()

	refused := func(t *testing.T, p *DefaultCertProvider, kv *mockKVStore, current, limit int64) {
		t.Helper()
		before := snapshot(kv)
		wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, current, limit)
		if after := snapshot(kv); !maps.Equal(before, after) {
			t.Errorf("the refused issue changed the store: %d keys before, %d after", len(before), len(after))
		}
	}

	t.Run("the limit is reached", func(t *testing.T) {
		p, kv, _ := initializeProvider(t)
		limitCertificates(t, limitedTenant, 2, p)
		for i := range 2 {
			if err := tryIssue(ctx, p, limitedTenant); err != nil {
				t.Fatalf("certificate %d of 2: %v", i+1, err)
			}
		}
		refused(t, p, kv, 2, 2)
	})

	// The tenant has no authority of its own yet, and a refused issue makes
	// none.
	t.Run("zero is none", func(t *testing.T) {
		p, kv, _ := initializeProvider(t)
		limitCertificates(t, limitedTenant, 0, p)
		refused(t, p, kv, 0, 0)
	})

	t.Run("minus one is no limit", func(t *testing.T) {
		p, kv, _ := initializeProvider(t)
		limitCertificates(t, limitedTenant, -1, p)
		for range 3 {
			if err := tryIssue(ctx, p, limitedTenant); err != nil {
				t.Fatalf("issue without a limit: %v", err)
			}
		}
		if got := issuedRecords(kv, limitedTenant); got != 3 {
			t.Errorf("%d records; want 3", got)
		}
	})

	t.Run("one tenant's certificates are not another's", func(t *testing.T) {
		p, _, _ := initializeProvider(t)
		limitCertificates(t, limitedTenant, 1, p)
		if err := tryIssue(ctx, p, "acme-two"); err != nil {
			t.Fatalf("issue for a tenant without a record: %v", err)
		}
		if err := tryIssue(ctx, p, limitedTenant); err != nil {
			t.Errorf("first certificate of the limited tenant: %v", err)
		}
	})
}

func TestIssueClientCert_RevokedAndExpiredDoNotCount(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), limitedTenant)

	t.Run("revoked", func(t *testing.T) {
		p, _, _ := initializeProvider(t)
		limitCertificates(t, limitedTenant, 1, p)
		serial, _ := issueFor(t, p, limitedTenant)
		wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, 1, 1)
		if _, err := p.RevokeCert(ctx, serial); err != nil {
			t.Fatalf("RevokeCert: %v", err)
		}
		if err := tryIssue(ctx, p, limitedTenant); err != nil {
			t.Fatalf("issue after the revocation: %v", err)
		}
		wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, 1, 1)
	})

	t.Run("expired", func(t *testing.T) {
		p, _, _ := initializeProvider(t)
		clock := useManualClock(p)
		limitCertificates(t, limitedTenant, 1, p)
		issueFor(t, p, limitedTenant)
		clock.advance(59 * time.Minute)
		wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, 1, 1)
		clock.advance(2 * time.Minute)
		if err := tryIssue(ctx, p, limitedTenant); err != nil {
			t.Fatalf("issue after the first expired: %v", err)
		}
	})

	// A homed tenant's record is in its home; a revocation's marker may be in
	// the system store alone.
	t.Run("a homed tenant's marker in the system store", func(t *testing.T) {
		p, sys, home, _ := newHomeRoutedProvider(t)
		limitCertificates(t, homedTenant, 1, p)
		serial, _ := issueFor(t, p, homedTenant)
		if got := issuedRecords(home, homedTenant); got != 1 {
			t.Fatalf("%d records in the home; want 1", got)
		}
		wantExceeded(t, tryIssue(ctx, p, homedTenant), homedTenant, 1, 1)
		if err := sys.Put(ctx, prefixCertsRevoked+serial, []byte("{}")); err != nil {
			t.Fatal(err)
		}
		if err := tryIssue(ctx, p, homedTenant); err != nil {
			t.Fatalf("issue after the revocation: %v", err)
		}
	})

	// The certificate ends with its authority when it asks for longer, and its
	// record says the same.
	t.Run("the record ends when the certificate does", func(t *testing.T) {
		p, kv, _ := initializeProvider(t)
		bundle, err := generateForTest(ctx, p, &testRequest{Username: "alice", TenantID: limitedTenant, TTL: 100 * 365 * 24 * time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		leaf := parsePEMCert(t, bundle.CertPEM)
		var record CertRecord
		if err := json.Unmarshal([]byte(snapshot(kv)[prefixCerts+limitedTenant+"/"+bundle.Serial]), &record); err != nil {
			t.Fatal(err)
		}
		if !record.ExpiresAt.Truncate(time.Second).Equal(leaf.NotAfter) {
			t.Errorf("record expires at %v; the certificate at %v", record.ExpiresAt, leaf.NotAfter)
		}
	})
}

// meetingStore holds the first write of a certificate record until a second
// one has come, so that both issues have counted before either has stored.
type meetingStore struct {
	*mockKVStore
	mu   sync.Mutex
	came int
	both chan struct{}
}

func (m *meetingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if strings.HasPrefix(writes[0].Key, prefixCerts) {
		m.mu.Lock()
		if m.came++; m.came == 2 {
			close(m.both)
		}
		m.mu.Unlock()
		select {
		case <-m.both:
		case <-ctx.Done():
			return false, ctx.Err()
		}
	}
	return m.mockKVStore.PutAllIfAllUnchanged(ctx, guards, writes)
}

func TestIssueClientCert_TwoAtOnceOneSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	first, kv, barrier := initializeProvider(t)
	// Both nodes find the tenant's authority in the store.
	if err := tryIssue(ctx, first, limitedTenant); err != nil {
		t.Fatal(err)
	}
	shared := &meetingStore{mockKVStore: kv, both: make(chan struct{})}
	nodes := []*DefaultCertProvider{
		NewDefaultProvider(shared, barrier, WithTrustDomain(sanTestDomain)),
		NewDefaultProvider(shared, barrier, WithTrustDomain(sanTestDomain)),
	}
	limitCertificates(t, limitedTenant, 2, nodes...)

	errs := make([]error, len(nodes))
	var wg sync.WaitGroup
	for i, p := range nodes {
		wg.Go(func() { errs[i] = tryIssue(ctx, p, limitedTenant) })
	}
	wg.Wait()

	refusal := errs[0]
	if refusal == nil {
		refusal = errs[1]
	} else if errs[1] != nil {
		t.Fatalf("neither issue got the last slot: %v; %v", errs[0], errs[1])
	}
	wantExceeded(t, refusal, limitedTenant, 2, 2)
	if got := issuedRecords(kv, limitedTenant); got != 2 {
		t.Errorf("%d records; want 2", got)
	}
}

func TestIssueClientCert_FirstAdminNeverRefused(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name         string
		limit, above int64
	}{
		{"no certificate allowed", 0, 0},
		{"the only certificate", 1, 0},
		{"a layer above has used the limit", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, kv, _ := initializeProvider(t)
			tenants := newLimitTenants(t, tc.limit)
			dimensions := quota.NewRegistry(false)
			if err := dimensions.AddCount("xkms", quota.ResourceCertificates.String(), func(context.Context, string) (int64, error) {
				return tc.above, nil
			}); err != nil {
				t.Fatal(err)
			}
			holdToLimits(p, tenants, dimensions)

			var second error
			_, err := tenants.CreateTenant(ctx, limitedTenant, "Limited", tenant.IsolationPrefix,
				tenant.WithFirstAdmin(tenant.FirstAdminBinderFunc(func(ctx context.Context, info *tenant.TenantInfo) error {
					if err := tryIssue(ctx, p, info.ID); err != nil {
						return err
					}
					second = tryIssue(ctx, p, info.ID)
					return nil
				})))
			if err != nil {
				t.Fatalf("create with a first administrator: %v", err)
			}
			wantExceeded(t, second, limitedTenant, 1+tc.above, tc.limit)
			wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, 1+tc.above, tc.limit)
			if got := issuedRecords(kv, limitedTenant); got != 1 {
				t.Errorf("%d records; want the first administrator's alone", got)
			}
		})
	}
}

func TestIssueClientCert_CertificatesOfALayerAboveCount(t *testing.T) {
	ctx := context.Background()
	p, kv, _ := initializeProvider(t)
	dimensions := limitCertificates(t, limitedTenant, 3, p)

	var failure error
	if err := dimensions.AddCount("xkms", quota.ResourceCertificates.String(), func(_ context.Context, tenantID string) (int64, error) {
		if tenantID != limitedTenant {
			t.Errorf("count asked for tenant %q", tenantID)
		}
		return 2, failure
	}); err != nil {
		t.Fatal(err)
	}

	if err := tryIssue(ctx, p, limitedTenant); err != nil {
		t.Fatalf("one of its own beside two of the layer's: %v", err)
	}
	wantExceeded(t, tryIssue(ctx, p, limitedTenant), limitedTenant, 3, 3)

	// What the layer has is unknown, so nothing is issued.
	failure = errors.New("the layer does not answer")
	before := snapshot(kv)
	var unavailable *quota.CountUnavailableError
	if err := tryIssue(ctx, p, limitedTenant); !errors.As(err, &unavailable) || !errors.Is(err, failure) {
		t.Errorf("issue while the count fails: err = %v; want *quota.CountUnavailableError", err)
	}
	if !maps.Equal(before, snapshot(kv)) {
		t.Error("the refused issue changed the store")
	}
}
