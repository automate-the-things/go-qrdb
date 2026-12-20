package service_test

import (
	"context"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// strictGateHost is an engineHost whose index-unique-strict feature is
// active only once strict is set; every other feature is active. Its reads
// go to the engine.
type strictGateHost struct {
	*engineHost
	strict bool
}

func (h *strictGateHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexUniqueStrict || h.strict
}

func (h *strictGateHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.eng.Lookup(ctx, query)
}

// newStrictGateIndexes builds an index service over a real MVCC engine with
// index-unique-strict inactive, and seeds records through transactions.
func newStrictGateIndexes(t *testing.T, records map[string]string) (service.IndexServicer, *strictGateHost) {
	t.Helper()
	txn, eh := newEngineTxn(t)
	ops := make([]service.Op, 0, len(records))
	for k, v := range records {
		ops = append(ops, put(k, v))
	}
	mustTxn(t, txn, nil, ops, nil)
	host := &strictGateHost{engineHost: eh}
	return service.NewIndexService(host, 1), host
}

// A same-owner re-create with the API's default options (Unique false) of
// a unique index a lenient create built is checked as a strict create once
// index-unique-strict is enabled: the retained definition is unique, so a
// duplicate the lenient build never read is refused (Codex round 11, PR
// #2711).
func TestIndexService_DefaultRecreateOfLenientUniqueIndexRefusesDuplicate(t *testing.T) {
	svc, host := newStrictGateIndexes(t, map[string]string{
		"user/1":     `{"email":"a@example.com"}`,
		"\xffuser/9": `{"email":"a@example.com"}`,
	})
	ctx := context.Background()
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{Unique: true}); err != nil {
		t.Fatalf("lenient unique create: %v", err)
	}

	host.strict = true
	err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{})
	if err == nil {
		t.Fatal("default re-create over a duplicate succeeded, want the unique conflict refusal")
	}
	// The refusal leaves the lenient index as it was.
	if got, want := queryKeys(t, svc, "a@example.com"), []string{"user/1"}; !slices.Equal(got, want) {
		t.Fatalf("after the refused re-create, a@example.com = %q, want %q", got, want)
	}
}

// The same default re-create without a duplicate rebuilds the index
// strictly, so a record the lenient build never read is indexed.
func TestIndexService_DefaultRecreateOfLenientUniqueIndexRepairsEntries(t *testing.T) {
	svc, host := newStrictGateIndexes(t, map[string]string{
		"user/1":     `{"email":"a@example.com"}`,
		"\xffuser/9": `{"email":"z@example.com"}`,
	})
	ctx := context.Background()
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{Unique: true}); err != nil {
		t.Fatalf("lenient unique create: %v", err)
	}
	if got := queryKeys(t, svc, "z@example.com"); len(got) != 0 {
		t.Fatalf("lenient build indexed %v, want the 0xFF record left out", got)
	}

	host.strict = true
	if err := svc.CreateIndex(ctx, "by_email", "email", service.IndexConfig{}); err != nil {
		t.Fatalf("default re-create: %v", err)
	}
	if got, want := queryKeys(t, svc, "z@example.com"), []string{"\xffuser/9"}; !slices.Equal(got, want) {
		t.Fatalf("after the default re-create, z@example.com = %q, want %q", got, want)
	}
	if got, want := queryKeys(t, svc, "a@example.com"), []string{"user/1"}; !slices.Equal(got, want) {
		t.Fatalf("after the default re-create, a@example.com = %q, want %q", got, want)
	}
}

func queryKeys(t *testing.T, svc service.IndexServicer, value string) []string {
	t.Helper()
	got, err := svc.Query(context.Background(), "by_email", []byte(value))
	if err != nil {
		t.Fatalf("Query %q: %v", value, err)
	}
	keys := make([]string, 0, len(got))
	for _, k := range got {
		keys = append(keys, string(k))
	}
	slices.Sort(keys)
	return keys
}
