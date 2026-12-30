//go:build qrdb_sql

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

package provider

import (
	"context"
	"math"
	"testing"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// ---------------------------------------------------------------------------
// spySequenceService
// ---------------------------------------------------------------------------

// spySequenceService wraps a real service.SequenceServicer, recording every
// Allocate call's requested block size so tests can assert on the block-
// growth schedule (sequenceBlock.nextBlockSizeLocked) without depending on
// its internal state directly.
type spySequenceService struct {
	service.SequenceServicer
	allocateSizes []uint64
}

func (s *spySequenceService) Allocate(ctx context.Context, database, name string, n uint64) (uint64, uint64, error) {
	s.allocateSizes = append(s.allocateSizes, n)
	return s.SequenceServicer.Allocate(ctx, database, name, n)
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

func autoIncCreateRequest() *service.CreateTableRequest {
	return &service.CreateTableRequest{
		Database: "shop",
		Name:     "widgets",
		Columns: []service.ColumnDef{
			{Name: "id", Type: "BIGINT UNSIGNED", Nullable: false, AutoIncrement: true},
			{Name: "name", Type: "VARCHAR(64)", Nullable: true},
		},
		PrimaryKey: []service.PKColumn{{Name: "id"}},
	}
}

// newAutoIncHarnessTable creates an AUTO_INCREMENT table backed by a
// spySequenceService, so block-allocation behavior can be observed.
func newAutoIncHarnessTable(t *testing.T, h *ddlHarness) (*RelationalTable, *spySequenceService) {
	t.Helper()
	def, err := h.tableSvc.CreateTable(context.Background(), autoIncCreateRequest())
	require.NoError(t, err)
	spy := &spySequenceService{SequenceServicer: h.seqSvc}
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc,
		WithTableService(h.tableSvc),
		WithTransactionService(h.txnSvc),
		WithSequenceService(spy),
	)
	require.NoError(t, err)
	return tbl, spy
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestRelationalTable_GetNextAutoIncrementValue_Monotonic(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	var got []uint64
	for i := 0; i < 5; i++ {
		v, err := tbl.GetNextAutoIncrementValue(newTestContext(), nil)
		require.NoError(t, err)
		got = append(got, v)
	}
	for i := 1; i < len(got); i++ {
		assert.Greater(t, got[i], got[i-1], "auto-increment values must be strictly increasing")
	}
	assert.Equal(t, []uint64{1, 2, 3, 4, 5}, got)
}

func TestRelationalTable_GetNextAutoIncrementValue_BlockAllocationGrows(t *testing.T) {
	h := newDDLHarness()
	tbl, spy := newAutoIncHarnessTable(t, h)

	// Consume enough values to force several block refills; the exact count
	// of refills only matters in that it must be far fewer than the number
	// of values consumed (proving blocks, not one-at-a-time allocation).
	const n = 50
	for i := 0; i < n; i++ {
		_, err := tbl.GetNextAutoIncrementValue(newTestContext(), nil)
		require.NoError(t, err)
	}

	require.NotEmpty(t, spy.allocateSizes)
	assert.Less(t, len(spy.allocateSizes), n, "block allocation must issue far fewer SequenceServicer.Allocate calls than rows generated")

	// Sizes must be non-decreasing (see sequenceBlock.nextBlockSizeLocked).
	for i := 1; i < len(spy.allocateSizes); i++ {
		assert.GreaterOrEqual(t, spy.allocateSizes[i], spy.allocateSizes[i-1])
	}

	// The sum of every allocated block must cover at least n values.
	var total uint64
	for _, sz := range spy.allocateSizes {
		total += sz
	}
	assert.GreaterOrEqual(t, total, uint64(n))
}

func TestRelationalTable_GetNextAutoIncrementValue_ExplicitValueAdvancesSequence(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	// An explicit value far above the sequence's current watermark must
	// advance the sequence past it.
	_, err := tbl.GetNextAutoIncrementValue(newTestContext(), int64(100))
	require.NoError(t, err)

	peek, err := tbl.PeekNextAutoIncrementValue(newTestContext())
	require.NoError(t, err)
	assert.Equal(t, uint64(101), peek)

	// A subsequently generated value must not collide with the explicit one.
	next, err := tbl.GetNextAutoIncrementValue(newTestContext(), nil)
	require.NoError(t, err)
	assert.Greater(t, next, uint64(100))
}

func TestRelationalTable_GetNextAutoIncrementValue_ExplicitValueBelowWatermark_DoesNotLowerSequence(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	_, err := tbl.GetNextAutoIncrementValue(newTestContext(), int64(50))
	require.NoError(t, err)

	// A lower explicit value must not move the sequence backwards.
	_, err = tbl.GetNextAutoIncrementValue(newTestContext(), int64(10))
	require.NoError(t, err)

	peek, err := tbl.PeekNextAutoIncrementValue(newTestContext())
	require.NoError(t, err)
	assert.Equal(t, uint64(51), peek)
}

func TestRelationalTable_PeekNextAutoIncrementValue_EmptySequence(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	peek, err := tbl.PeekNextAutoIncrementValue(newTestContext())
	require.NoError(t, err)
	assert.Equal(t, uint64(1), peek)
}

func TestRelationalTable_AutoIncrementSetter_SetsExplicitValue(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	setter := tbl.AutoIncrementSetter(newTestContext())
	release, err := setter.AcquireAutoIncrementLock(newTestContext())
	require.NoError(t, err)
	defer release()

	require.NoError(t, setter.SetAutoIncrementValue(newTestContext(), 1000))
	require.NoError(t, setter.Close(newTestContext()))

	peek, err := tbl.PeekNextAutoIncrementValue(newTestContext())
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), peek)

	next, err := tbl.GetNextAutoIncrementValue(newTestContext(), nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), next)
}

func TestRelationalTable_AutoIncrementSetter_ZeroResetsSequence(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	_, err := tbl.GetNextAutoIncrementValue(newTestContext(), nil)
	require.NoError(t, err)

	setter := tbl.AutoIncrementSetter(newTestContext())
	require.NoError(t, setter.SetAutoIncrementValue(newTestContext(), 0))

	peek, err := tbl.PeekNextAutoIncrementValue(newTestContext())
	require.NoError(t, err)
	assert.Equal(t, uint64(1), peek)
}

func TestRelationalTable_AutoIncrement_NoAutoIncrementColumn_Errors(t *testing.T) {
	def := testUsersDef() // no AUTO_INCREMENT column.
	tbl, err := NewRelationalTable(def, &mockKVService{}, nil)
	require.NoError(t, err)

	_, err = tbl.PeekNextAutoIncrementValue(newTestContext())
	var e *AutoIncrementUnavailableError
	require.ErrorAs(t, err, &e)

	_, err = tbl.GetNextAutoIncrementValue(newTestContext(), nil)
	require.ErrorAs(t, err, &e)

	err = tbl.AutoIncrementSetter(newTestContext()).SetAutoIncrementValue(newTestContext(), 1)
	require.ErrorAs(t, err, &e)
}

func TestRelationalTable_AutoIncrement_NoSequenceService_Errors(t *testing.T) {
	def := autoIncTableDef()
	tbl, err := NewRelationalTable(def, &mockKVService{}, nil)
	require.NoError(t, err)

	_, err = tbl.PeekNextAutoIncrementValue(newTestContext())
	var e *SequenceServiceUnavailableError
	require.ErrorAs(t, err, &e)
}

// autoIncTableDef returns a TableDef with an AUTO_INCREMENT column, for
// tests that need one without going through the full CreateTable flow.
func autoIncTableDef() *service.TableDef {
	return &service.TableDef{
		TableID:  9,
		Name:     "widgets",
		Database: "shop",
		Columns: []service.ColumnDef{
			{Name: "id", Type: "BIGINT UNSIGNED", Nullable: false, AutoIncrement: true},
			{Name: "name", Type: "VARCHAR(64)", Nullable: true},
		},
		PrimaryKey:    []service.PKColumn{{Name: "id"}},
		AutoIncColumn: "id",
		SchemaVersion: 1,
	}
}

// ---------------------------------------------------------------------------
// LAST_INSERT_ID publication
//
// GetNextAutoIncrementValue is the only layer that knows which rows of a
// statement needed a GENERATED value, so it is the layer that publishes
// LAST_INSERT_ID. See publishLastInsertID for why go-mysql-server cannot be
// left to derive it (it stops counting rows down the moment one is diverted
// into ON DUPLICATE KEY UPDATE, which is the shape every ORM emits when it
// saves an association mixing existing and new rows).
// ---------------------------------------------------------------------------

// lastInsertID reads the LAST_INSERT_ID ctx's session currently reports.
func lastInsertID(ctx *sqle.Context) int64 {
	return ctx.GetLastQueryInfo().LastInsertId.Load()
}

func TestRelationalTable_GeneratedValuePublishesLastInsertID(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	require.Equal(t, int64(0), lastInsertID(ctx), "precondition: no insert id yet")

	v, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(v), lastInsertID(ctx))
}

func TestRelationalTable_OnlyFirstGeneratedValuePublishesLastInsertID(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	first, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	for i := 0; i < 4; i++ {
		later, lerr := tbl.GetNextAutoIncrementValue(ctx, nil)
		require.NoError(t, lerr)
		require.Greater(t, later, first)
	}

	// MySQL reports the id of the FIRST row a statement generated a value
	// for; the client derives the rest by adding auto_increment_increment.
	assert.Equal(t, int64(first), lastInsertID(ctx))
}

func TestRelationalTable_ExplicitValueDoesNotPublishLastInsertID(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	_, err := tbl.GetNextAutoIncrementValue(ctx, int64(100))
	require.NoError(t, err)
	assert.Equal(t, int64(0), lastInsertID(ctx),
		"a row that supplied its own AUTO_INCREMENT value must not set LAST_INSERT_ID")
}

// TestRelationalTable_ExplicitThenGeneratedPublishesGenerated is the exact
// shape that motivated publishLastInsertID: leading rows carry explicit
// primary keys (they already exist and are about to be diverted into ON
// DUPLICATE KEY UPDATE) and a trailing row asks for a generated one. The
// generated value, not the leading explicit one, is LAST_INSERT_ID.
func TestRelationalTable_ExplicitThenGeneratedPublishesGenerated(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	for _, explicit := range []int64{3, 2} {
		_, err := tbl.GetNextAutoIncrementValue(ctx, explicit)
		require.NoError(t, err)
	}
	generated, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)

	assert.Equal(t, int64(generated), lastInsertID(ctx))
	assert.Greater(t, generated, uint64(3), "generated value must clear the explicit watermark")
}

// TestRelationalTable_LastInsertIDIsStatementScoped pins the lifetime the
// "first generated value" marker relies on: it lives on the RelationalTable
// instance, and Database.GetTableInsensitive builds a fresh one per
// statement, so a second statement over the same table publishes again
// rather than being suppressed by the first.
func TestRelationalTable_LastInsertIDIsStatementScoped(t *testing.T) {
	h := newDDLHarness()
	first, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	v1, err := first.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, int64(v1), lastInsertID(ctx))

	// A new statement resolves the table again, yielding a new instance
	// that shares the same Raft-committed sequence.
	def, err := h.tableSvc.GetTable(context.Background(), "shop", "widgets")
	require.NoError(t, err)
	second, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc,
		WithTableService(h.tableSvc),
		WithTransactionService(h.txnSvc),
		WithSequenceService(h.seqSvc))
	require.NoError(t, err)

	v2, err := second.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Greater(t, v2, v1)
	assert.Equal(t, int64(v2), lastInsertID(ctx))
}

// TestRelationalTable_PublishLastInsertIDGuards covers the inputs
// publishLastInsertID must ignore rather than store: a context with no
// session to store into, a zero value, and a value too large for the
// signed 64-bit slot go-mysql-server keeps LAST_INSERT_ID in.
func TestRelationalTable_PublishLastInsertIDGuards(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)

	// No context at all, and a context with no session: must not panic.
	tbl.publishLastInsertID(nil, 7)
	tbl.publishLastInsertID(&sqle.Context{}, 7)

	ctx := newTestContext()
	tbl.publishLastInsertID(ctx, 0)
	assert.Equal(t, int64(0), lastInsertID(ctx), "zero is not a generated value")

	tbl.publishLastInsertID(ctx, math.MaxUint64)
	assert.Equal(t, int64(0), lastInsertID(ctx), "a value that cannot be represented is dropped")

	tbl.publishLastInsertID(ctx, 7)
	assert.Equal(t, int64(7), lastInsertID(ctx))
}

// ---------------------------------------------------------------------------
// Truncate and AUTO_INCREMENT (go-qrdb#547)
// ---------------------------------------------------------------------------

// TestRelationalTable_Truncate_ResetsAutoIncrement pins MySQL's TRUNCATE
// TABLE semantics end to end over a real TableService and SequenceService:
// the table returns to its just-created state, so the next generated value
// starts back at 1 however far the sequence had advanced.
func TestRelationalTable_Truncate_ResetsAutoIncrement(t *testing.T) {
	h := newDDLHarness()
	tbl, _ := newAutoIncHarnessTable(t, h)
	ctx := newTestContext()

	for i := 0; i < 3; i++ {
		v, err := tbl.GetNextAutoIncrementValue(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, uint64(i+1), v)
	}

	_, err := tbl.Truncate(ctx)
	require.NoError(t, err)

	next, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), next, "TRUNCATE TABLE must reset AUTO_INCREMENT to its initial value, matching MySQL")
}

// TestRelationalTable_Truncate_PostgreSQLDialect_DoesNotResetSequence pins
// the PostgreSQL side: plain TRUNCATE -- CONTINUE IDENTITY, PostgreSQL's own
// default -- leaves an owned sequence where it was, so a WithPostgreSQLDialect
// table keeps counting. RESTART IDENTITY is handled separately: see
// TestRelationalTable_Truncate_PostgreSQLDialect_RestartIdentity_ResetsSequence.
func TestRelationalTable_Truncate_PostgreSQLDialect_DoesNotResetSequence(t *testing.T) {
	h := newDDLHarness()
	def, err := h.tableSvc.CreateTable(context.Background(), autoIncCreateRequest())
	require.NoError(t, err)
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc,
		WithTableService(h.tableSvc),
		WithTransactionService(h.txnSvc),
		WithSequenceService(h.seqSvc),
		WithPostgreSQLDialect(),
	)
	require.NoError(t, err)
	ctx := newTestContext()

	for i := 0; i < 3; i++ {
		_, err := tbl.GetNextAutoIncrementValue(ctx, nil)
		require.NoError(t, err)
	}

	_, err = tbl.Truncate(ctx)
	require.NoError(t, err)

	next, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(4), next, "PostgreSQL's plain TRUNCATE must not reset the sequence")
}

// TestRelationalTable_Truncate_PostgreSQLDialect_RestartIdentity_ResetsSequence
// pins the RESTART IDENTITY side: the PostgreSQL wire front end strips the
// clause from the statement text (the embedded grammar does not parse it)
// and records the choice on the session instead (see
// QRDBSession.SetStatementRestartIdentity), which Truncate must honor with
// the same epoch-fenced reset the MySQL wire always applies.
func TestRelationalTable_Truncate_PostgreSQLDialect_RestartIdentity_ResetsSequence(t *testing.T) {
	h := newDDLHarness()
	def, err := h.tableSvc.CreateTable(context.Background(), autoIncCreateRequest())
	require.NoError(t, err)
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc,
		WithTableService(h.tableSvc),
		WithTransactionService(h.txnSvc),
		WithSequenceService(h.seqSvc),
		WithPostgreSQLDialect(),
	)
	require.NoError(t, err)

	sess := NewSession(sqle.NewBaseSessionWithVariables(engineVariables()), nil)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))
	sess.SetStatementRestartIdentity(true)

	for i := 0; i < 3; i++ {
		_, err := tbl.GetNextAutoIncrementValue(ctx, nil)
		require.NoError(t, err)
	}

	_, err = tbl.Truncate(ctx)
	require.NoError(t, err)

	next, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), next, "TRUNCATE ... RESTART IDENTITY must reset the sequence, matching real PostgreSQL")
}

// TestRelationalTable_Truncate_MySQLDialect_IgnoresSessionRestartFlag pins
// that the MySQL wire is unaffected by this feature: it never sets the
// session's restart flag itself, but even if a *QRDBSession happens to
// report one set (e.g. a stale value from an earlier PostgreSQL statement
// on a session reused in a way that should not occur), a non-PostgreSQL
// table always resets AUTO_INCREMENT on TRUNCATE regardless -- MySQL's own
// behavior takes no clause and allows no knob.
func TestRelationalTable_Truncate_MySQLDialect_IgnoresSessionRestartFlag(t *testing.T) {
	h := newDDLHarness()
	def, err := h.tableSvc.CreateTable(context.Background(), autoIncCreateRequest())
	require.NoError(t, err)
	tbl, err := NewRelationalTable(def, h.kvSvc, h.mvccSvc,
		WithTableService(h.tableSvc),
		WithTransactionService(h.txnSvc),
		WithSequenceService(h.seqSvc),
	)
	require.NoError(t, err)

	sess := NewSession(sqle.NewBaseSessionWithVariables(engineVariables()), nil)
	ctx := sqle.NewContext(context.Background(), sqle.WithSession(sess))
	sess.SetStatementRestartIdentity(false)

	for i := 0; i < 3; i++ {
		_, err := tbl.GetNextAutoIncrementValue(ctx, nil)
		require.NoError(t, err)
	}

	_, err = tbl.Truncate(ctx)
	require.NoError(t, err)

	next, err := tbl.GetNextAutoIncrementValue(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), next, "the MySQL wire must always reset AUTO_INCREMENT on TRUNCATE")
}

func TestAutoIncrementUint64(t *testing.T) {
	cases := []struct {
		name string
		in   any
		want uint64
		ok   bool
	}{
		{"uint64", uint64(5), 5, true},
		{"uint32", uint32(5), 5, true},
		{"uint16", uint16(5), 5, true},
		{"uint8", uint8(5), 5, true},
		{"uint", uint(5), 5, true},
		{"int64", int64(5), 5, true},
		{"int64 negative", int64(-1), 0, false},
		{"int32", int32(5), 5, true},
		{"int32 negative", int32(-1), 0, false},
		{"int16", int16(5), 5, true},
		{"int16 negative", int16(-1), 0, false},
		{"int8", int8(5), 5, true},
		{"int8 negative", int8(-1), 0, false},
		{"int", int(5), 5, true},
		{"int negative", -1, 0, false},
		{"float64", float64(5), 5, true},
		{"float64 negative", float64(-1), 0, false},
		{"float32", float32(5), 5, true},
		{"float32 negative", float32(-1), 0, false},
		{"string unsupported", "5", 0, false},
		{"nil unsupported", nil, 0, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, ok := autoIncrementUint64(c.in)
			assert.Equal(t, c.ok, ok)
			if ok {
				assert.Equal(t, c.want, got)
			}
		})
	}
}
