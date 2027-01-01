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

package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApplyRangeOptionsDefaults(t *testing.T) {
	opts := ApplyRangeOptions(nil)
	if opts.Limit != 0 {
		t.Errorf("default Limit = %d, want 0", opts.Limit)
	}
	if opts.Revision != 0 {
		t.Errorf("default Revision = %d, want 0", opts.Revision)
	}
	if opts.CountOnly {
		t.Error("default CountOnly = true, want false")
	}
	if opts.KeysOnly {
		t.Error("default KeysOnly = true, want false")
	}
}

func TestApplyRangeOptionsWithLimit(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithLimit(100)})
	if opts.Limit != 100 {
		t.Errorf("Limit = %d, want 100", opts.Limit)
	}
}

func TestApplyRangeOptionsWithRevision(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithRevision(42)})
	if opts.Revision != 42 {
		t.Errorf("Revision = %d, want 42", opts.Revision)
	}
}

func TestApplyRangeOptionsWithCountOnly(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithCountOnly()})
	if !opts.CountOnly {
		t.Error("CountOnly = false, want true")
	}
}

func TestApplyRangeOptionsWithKeysOnly(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithKeysOnly()})
	if !opts.KeysOnly {
		t.Error("KeysOnly = false, want true")
	}
}

func TestApplyRangeOptionsWithSort(t *testing.T) {
	opts := ApplyRangeOptions([]RangeOption{WithSort(SortDescend, SortByModRevision)})
	if opts.SortOrder != SortDescend {
		t.Errorf("SortOrder = %d, want SortDescend", opts.SortOrder)
	}
	if opts.SortTarget != SortByModRevision {
		t.Errorf("SortTarget = %d, want SortByModRevision", opts.SortTarget)
	}
}

func TestPrivilegeMask_HasAndHasAny(t *testing.T) {
	m := PrivilegeSelect | PrivilegeInsert

	assert.True(t, m.Has(PrivilegeSelect))
	assert.True(t, m.Has(PrivilegeSelect|PrivilegeInsert))
	assert.False(t, m.Has(PrivilegeSelect|PrivilegeDelete),
		"Has must require every requested privilege, not any of them")
	assert.True(t, m.HasAny(PrivilegeSelect|PrivilegeDelete))
	assert.False(t, m.HasAny(PrivilegeDelete))
	assert.True(t, m.Has(0), "an empty requirement is always satisfied")
}

func TestPrivilegeMask_NamesFollowMySQLOrder(t *testing.T) {
	m := PrivilegeDelete | PrivilegeSelect | PrivilegeGrantOption

	assert.Equal(t, []string{"SELECT", "DELETE", "GRANT OPTION"}, m.Names())
	assert.Empty(t, PrivilegeMask(0).Names())
}

func TestPrivilegeMask_String(t *testing.T) {
	tests := []struct {
		name string
		mask PrivilegeMask
		want string
	}{
		{"none is USAGE", 0, "USAGE"},
		{"grant option alone is still USAGE", PrivilegeGrantOption, "USAGE"},
		{"the full set collapses", PrivilegeAll, PrivilegeAllName},
		{"the full set plus grant option still collapses", PrivilegeAll | PrivilegeGrantOption, PrivilegeAllName},
		{"a partial set lists its names", PrivilegeSelect | PrivilegeUpdate, "SELECT, UPDATE"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tc.mask.String())
		})
	}
}

func TestPrivilegeAll_ExcludesGrantOption(t *testing.T) {
	assert.False(t, PrivilegeAll.HasAny(PrivilegeGrantOption),
		"GRANT ALL PRIVILEGES must not confer GRANT OPTION, matching MySQL")
}

func TestPrivilegeByName(t *testing.T) {
	tests := []struct {
		in     string
		want   PrivilegeMask
		wantOk bool
	}{
		{"SELECT", PrivilegeSelect, true},
		{"select", PrivilegeSelect, true},
		{"  Grant Option  ", PrivilegeGrantOption, true},
		{PrivilegeAllName, PrivilegeAll, true},
		{"SUPER", 0, false},
		{"", 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.in, func(t *testing.T) {
			got, ok := PrivilegeByName(tc.in)
			assert.Equal(t, tc.wantOk, ok)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestPrivilegeMask_JSONRoundTrip(t *testing.T) {
	for _, mask := range []PrivilegeMask{
		0,
		PrivilegeSelect,
		PrivilegeAll,
		PrivilegeAll | PrivilegeGrantOption,
	} {
		data, err := json.Marshal(mask)
		require.NoError(t, err)

		var back PrivilegeMask
		require.NoError(t, json.Unmarshal(data, &back))
		assert.Equal(t, mask, back)
	}
}

func TestPrivilegeMask_JSONIsNamesNotAnInteger(t *testing.T) {
	data, err := json.Marshal(PrivilegeSelect | PrivilegeInsert)
	require.NoError(t, err)
	assert.JSONEq(t, `["SELECT","INSERT"]`, string(data),
		"a stored record must be readable, and must not freeze the bit assignments")
}

func TestPrivilegeMask_UnmarshalRejectsUnknownName(t *testing.T) {
	var mask PrivilegeMask
	err := json.Unmarshal([]byte(`["SELECT","TELEPORT"]`), &mask)

	var unknown *PrivilegeUnknownNameError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, "TELEPORT", unknown.Name)
}

func TestPrivilegeMask_UnmarshalRejectsNonArray(t *testing.T) {
	var mask PrivilegeMask
	assert.Error(t, json.Unmarshal([]byte(`3`), &mask))
}

// ---------------------------------------------------------------------------
// PrivilegeSet tiers
// ---------------------------------------------------------------------------

func TestPrivilegeSet_TierResolution(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Privileges: PrivilegeSelect})
	set.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeInsert})
	set.grant(PrivilegeGrant{Table: "orders", Column: "total", Privileges: PrivilegeUpdate})

	assert.Equal(t, PrivilegeSelect|PrivilegeInsert, set.Table("orders"),
		"the table tier must include the database tier above it")
	assert.Equal(t, PrivilegeSelect, set.Table("customers"))
	assert.Equal(t, PrivilegeSelect|PrivilegeInsert|PrivilegeUpdate, set.Column("orders", "total"),
		"the column tier must include both tiers above it")
	assert.Equal(t, PrivilegeSelect|PrivilegeInsert, set.Column("orders", "id"))
}

func TestPrivilegeSet_AnyAndAnyOnTable(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Table: "orders", Column: "total", Privileges: PrivilegeUpdate})

	assert.Equal(t, PrivilegeUpdate, set.Any(),
		"a column-only grant still makes the database reachable")
	assert.Equal(t, PrivilegeUpdate, set.AnyOnTable("orders"))
	assert.Equal(t, PrivilegeMask(0), set.AnyOnTable("customers"))
}

func TestPrivilegeSet_NilReceiverIsAnEmptySet(t *testing.T) {
	var set *PrivilegeSet

	assert.Equal(t, PrivilegeMask(0), set.Table("orders"))
	assert.Equal(t, PrivilegeMask(0), set.Column("orders", "id"))
	assert.Equal(t, PrivilegeMask(0), set.AnyOnTable("orders"))
	assert.Equal(t, PrivilegeMask(0), set.Any())
	assert.Nil(t, set.Tables())
	assert.Nil(t, set.Columns("orders"))
}

func TestPrivilegeSet_TablesAndColumnsAreSorted(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect})
	set.grant(PrivilegeGrant{Table: "customers", Column: "zip", Privileges: PrivilegeSelect})
	set.grant(PrivilegeGrant{Table: "customers", Column: "age", Privileges: PrivilegeSelect})

	assert.Equal(t, []string{"customers", "orders"}, set.Tables())
	assert.Equal(t, []string{"age", "zip"}, set.Columns("customers"))
}

func TestPrivilegeSet_RevokePrunesEmptyTiers(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect})
	set.grant(PrivilegeGrant{Table: "orders", Column: "total", Privileges: PrivilegeUpdate})

	set.revoke(PrivilegeGrant{Table: "orders", Column: "total", Privileges: PrivilegeUpdate})
	assert.Empty(t, set.OnColumns, "an emptied column tier must be pruned")

	set.revoke(PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect})
	assert.Empty(t, set.OnTables, "an emptied table tier must be pruned")
	assert.True(t, set.IsEmpty())
}

func TestPrivilegeSet_RevokeUnheldPrivilegeIsANoOp(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect})

	set.revoke(PrivilegeGrant{Table: "customers", Privileges: PrivilegeSelect})
	set.revoke(PrivilegeGrant{Table: "orders", Column: "nope", Privileges: PrivilegeSelect})

	assert.Equal(t, PrivilegeSelect, set.Table("orders"))
}

func TestPrivilegeSet_IsEmpty(t *testing.T) {
	assert.True(t, newPrivilegeSet("shop", "alice@%").IsEmpty())

	dbTier := newPrivilegeSet("shop", "alice@%")
	dbTier.grant(PrivilegeGrant{Privileges: PrivilegeSelect})
	assert.False(t, dbTier.IsEmpty())

	tableTier := newPrivilegeSet("shop", "alice@%")
	tableTier.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect})
	assert.False(t, tableTier.IsEmpty())

	columnTier := newPrivilegeSet("shop", "alice@%")
	columnTier.grant(PrivilegeGrant{Table: "orders", Column: "id", Privileges: PrivilegeSelect})
	assert.False(t, columnTier.IsEmpty())
}

func TestPrivilegeSet_JSONRoundTrip(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Privileges: PrivilegeSelect})
	set.grant(PrivilegeGrant{Table: "orders", Privileges: PrivilegeInsert | PrivilegeGrantOption})
	set.grant(PrivilegeGrant{Table: "orders", Column: "total", Privileges: PrivilegeUpdate})

	data, err := json.Marshal(set)
	require.NoError(t, err)

	var back PrivilegeSet
	require.NoError(t, json.Unmarshal(data, &back))
	assert.Equal(t, set.OnDatabase, back.OnDatabase)
	assert.Equal(t, set.OnTables, back.OnTables)
	assert.Equal(t, set.OnColumns, back.OnColumns)
}

func TestValidateGrantee(t *testing.T) {
	assert.NoError(t, ValidateGrantee("alice@%"))
	assert.NoError(t, ValidateGrantee("svc.reporting@%"))

	for _, bad := range []string{"", "a/b", "__latch", "__epoch"} {
		var invalid *PrivilegeInvalidGranteeError
		assert.ErrorAs(t, ValidateGrantee(bad), &invalid, "expected %q to be rejected", bad)
	}
}

func TestPrivilegeErrors_Messages(t *testing.T) {
	cause := errors.New("boom")

	tests := []struct {
		name     string
		err      error
		contains []string
	}{
		{
			name:     "empty database",
			err:      &PrivilegeEmptyDatabaseError{},
			contains: []string{"service:", "database"},
		},
		{
			name:     "invalid grantee",
			err:      &PrivilegeInvalidGranteeError{Grantee: "a/b", Reason: "bad"},
			contains: []string{`"a/b"`, "bad"},
		},
		{
			name:     "no grants",
			err:      &PrivilegeNoGrantsError{},
			contains: []string{"at least one grant"},
		},
		{
			name:     "column without table",
			err:      &PrivilegeColumnWithoutTableError{Column: "total"},
			contains: []string{`"total"`, "without a table"},
		},
		{
			name:     "unknown privilege name",
			err:      &PrivilegeUnknownNameError{Name: "TELEPORT"},
			contains: []string{`"TELEPORT"`},
		},
		{
			name:     "metadata",
			err:      &PrivilegeMetadataError{Op: "unmarshal", Err: cause},
			contains: []string{"unmarshal", "boom"},
		},
		{
			name:     "conflict",
			err:      &PrivilegeConflictError{Database: "shop", Grantee: "alice@%", Err: cause},
			contains: []string{"shop", "alice@%"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			msg := tc.err.Error()
			require.NotEmpty(t, msg)
			assert.True(t, strings.HasPrefix(msg, "service: "),
				"every error must identify its origin package, got %q", msg)
			for _, want := range tc.contains {
				assert.Contains(t, msg, want)
			}
		})
	}
}

func TestPrivilegeErrors_Unwrap(t *testing.T) {
	cause := errors.New("boom")

	assert.ErrorIs(t, &PrivilegeMetadataError{Op: "read", Err: cause}, cause)
	assert.ErrorIs(t, &PrivilegeConflictError{Database: "shop", Grantee: "alice@%", Err: cause}, cause)
}

// TestPrivilegeSet_AnyCoversEveryTier pins that Any consults all three tiers,
// which is what CheckDatabase relies on to decide a database is reachable.
func TestPrivilegeSet_AnyCoversEveryTier(t *testing.T) {
	tests := []struct {
		name  string
		grant PrivilegeGrant
	}{
		{"database tier", PrivilegeGrant{Privileges: PrivilegeSelect}},
		{"table tier", PrivilegeGrant{Table: "orders", Privileges: PrivilegeSelect}},
		{"column tier", PrivilegeGrant{Table: "orders", Column: "id", Privileges: PrivilegeSelect}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			set := newPrivilegeSet("shop", "alice@%")
			set.grant(tc.grant)
			assert.Equal(t, PrivilegeSelect, set.Any())
		})
	}
}

// TestPrivilegeSet_RevokeColumnsOnAbsentTable pins the no-op path, which a
// REVOKE naming a table the grantee never held reaches.
func TestPrivilegeSet_RevokeColumnsOnAbsentTable(t *testing.T) {
	set := newPrivilegeSet("shop", "alice@%")
	set.grant(PrivilegeGrant{Table: "orders", Column: "id", Privileges: PrivilegeSelect})

	set.revokeColumns("customers", "", PrivilegeSelect)
	assert.Equal(t, PrivilegeSelect, set.Column("orders", "id"))

	set.revokeColumns("orders", "other", PrivilegeSelect)
	assert.Equal(t, PrivilegeSelect, set.Column("orders", "id"),
		"revoking a column that is not held must leave the held one alone")
}

// TestDecodePrivilegeSet_EmptyValue pins that a zero-length stored value
// decodes as an empty record rather than as a JSON error, which is what a
// tombstoned key can legitimately read back as.
func TestDecodePrivilegeSet_EmptyValue(t *testing.T) {
	set, err := decodePrivilegeSet(nil, "shop", "alice@%")
	require.NoError(t, err)
	assert.True(t, set.IsEmpty())
	assert.Equal(t, "shop", set.Database)
	assert.Equal(t, "alice@%", set.Grantee)
}

// stagedFailStore fails the Nth Get made against it and serves every other
// call from the wrapped store. It exists so that Resolve's staged read can be
// interrupted at a chosen stage -- latch, then grantee epoch, then record --
// which is the only way to reach the later stages' error paths.
type stagedFailStore struct {
	*fakeCatalogStore
	failAt int
	calls  int
	err    error
}

func (s *stagedFailStore) Get(ctx context.Context, key string) ([]byte, error) {
	s.calls++
	if s.calls == s.failAt {
		return nil, s.err
	}
	return s.fakeCatalogStore.Get(ctx, key)
}

// newStagedFailService builds a PrivilegeService whose failAt-th Get fails.
func newStagedFailService(failAt int, err error) (*PrivilegeService, *stagedFailStore) {
	store := newFakeCatalogStore()
	staged := &stagedFailStore{fakeCatalogStore: store, failAt: failAt, err: err}
	return NewPrivilegeService(staged, store, store), staged
}

// TestPrivilegeService_ResolvePropagatesStagedReadErrors pins each stage of
// Resolve's staged read: the latch, then the grantee's epoch (only reached
// once the database is latched), then the record itself.
func TestPrivilegeService_ResolvePropagatesStagedReadErrors(t *testing.T) {
	tests := []struct {
		name   string
		failAt int
	}{
		{"latch read", 1},
		{"grantee epoch read", 2},
		{"record read", 3},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sentinel := errors.New("read failed at stage")
			svc, staged := newStagedFailService(0, sentinel)
			ctx := context.Background()

			grantSelect(t, svc, "shop", "alice@%", "orders")

			// Arm the injector only now, so the setup grant's own reads do
			// not consume the budget.
			staged.calls = 0
			staged.failAt = tc.failAt

			_, err := svc.Resolve(ctx, &ResolvePrivilegesRequest{Database: "shop", Grantee: "alice@%"})
			var metadata *PrivilegeMetadataError
			require.ErrorAs(t, err, &metadata)
			assert.ErrorIs(t, err, sentinel)
		})
	}
}
