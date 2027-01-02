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
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lockClauses are the two clauses that make a SELECT a locking read.
var lockClauses = []string{"FOR UPDATE", "FOR SHARE"}

// ids renders row ids as rowValues returns them.
func ids(want ...int64) []any {
	out := make([]any, len(want))
	for i, id := range want {
		out[i] = id
	}
	return out
}

// TestIndexEquality_LockingReadFindsCurrentRows shows that a locking read of
// an indexed equality selects its rows from the latest committed data and the
// transaction's own writes, and that a plain read keeps the snapshot.
func TestIndexEquality_LockingReadFindsCurrentRows(t *testing.T) {
	shapes := []struct {
		name, keys string
		// idIsKey says a row can be addressed by id alone, which
		// lockedIDs needs to probe one row at a time.
		idIsKey bool
	}{
		{"non-unique", "PRIMARY KEY (id), KEY k (v)", true},
		{"leading column", "PRIMARY KEY (id), KEY k (v, a)", true},
		{"leading column of unique", "PRIMARY KEY (id), UNIQUE KEY k (v, id)", true},
		{"leading column of primary key", "PRIMARY KEY (v, id)", false},
	}
	conditions := []string{"v = 'a'", "v IN ('a', 'nothing')"}

	for _, shape := range shapes {
		for _, where := range conditions {
			for _, clause := range lockClauses {
				t.Run(shape.name+"/"+where+"/"+clause, func(t *testing.T) {
					h := newLockHarness(t)
					reader, other := h.conn(t), h.conn(t)
					reader.must("CREATE TABLE u (id BIGINT NOT NULL, a BIGINT NOT NULL, b BIGINT NULL, v VARCHAR(16) NOT NULL, " + shape.keys + ")")
					reader.must("INSERT INTO u (id, a, v) VALUES (1,0,'a'), (2,0,'z'), (3,0,'a'), (4,0,'z'), (5,0,'a'), (6,0,'a'), (7,0,'z')")

					reader.must("BEGIN")
					plain := "SELECT id FROM u WHERE " + where + " ORDER BY id"
					snapshot := ids(1, 3, 5, 6)
					require.Equal(t, snapshot, rowValues(reader.must(plain)))

					// Another session commits: 2 starts to match, 3 stops
					// matching, 6 is deleted and 8 is inserted.
					other.must("UPDATE u SET v = 'a' WHERE id = 2")
					other.must("UPDATE u SET v = 'z' WHERE id = 3")
					other.must("DELETE FROM u WHERE id = 6")
					other.must("INSERT INTO u (id, a, v) VALUES (8, 0, 'a')")
					require.Equal(t, snapshot, rowValues(reader.must(plain)), "a plain read keeps its snapshot")

					// The transaction's own writes: 4 starts to match, 5
					// stops matching and 9 is inserted.
					reader.must("UPDATE u SET v = 'a' WHERE id = 4")
					reader.must("UPDATE u SET v = 'z' WHERE id = 5")
					reader.must("INSERT INTO u (id, a, v) VALUES (9, 0, 'a')")

					want := ids(1, 2, 4, 8, 9)
					assert.Equal(t, want, rowValues(reader.must(plain+" "+clause)))

					if shape.idIsKey {
						other.must("BEGIN")
						assert.Equal(t, want, lockedIDs(t, other, 9), "exactly the returned rows are locked")
						other.must("ROLLBACK")
					}

					// The rows found are writable: the commit is not
					// refused for a change made after the snapshot.
					reader.must("UPDATE u SET b = 1 WHERE v = 'a' AND id = 2")
					reader.must("COMMIT")
					assert.Equal(t, want, rowValues(other.must(plain)))
					assert.Equal(t, ids(2), rowValues(other.must("SELECT id FROM u WHERE b = 1")))
				})
			}
		}
	}
}

// TestIndexEquality_LockingReadOfUniqueValueFindsItsCurrentRow is the same for
// a unique index, where one point read answers the lookup.
func TestIndexEquality_LockingReadOfUniqueValueFindsItsCurrentRow(t *testing.T) {
	cases := []struct {
		name    string
		changes []string
		want    []any
	}{
		{"stops matching", []string{"UPDATE u SET v = 'z' WHERE id = 1"}, ids()},
		{"deleted", []string{"DELETE FROM u WHERE id = 1"}, ids()},
		{"another row starts to match", []string{"UPDATE u SET v = 'z' WHERE id = 1", "UPDATE u SET v = 'a' WHERE id = 2"}, ids(2)},
		{"another row is inserted", []string{"DELETE FROM u WHERE id = 1", "INSERT INTO u VALUES (3, 'a')"}, ids(3)},
	}
	for _, tc := range cases {
		for _, clause := range lockClauses {
			t.Run(tc.name+"/"+clause, func(t *testing.T) {
				h := newLockHarness(t)
				reader, other := h.conn(t), h.conn(t)
				reader.must("CREATE TABLE u (id BIGINT PRIMARY KEY, v VARCHAR(16) NULL, UNIQUE KEY k (v))")
				reader.must("INSERT INTO u VALUES (1,'a'), (2,'b')")

				reader.must("BEGIN")
				const plain = "SELECT id FROM u WHERE v = 'a'"
				require.Equal(t, ids(1), rowValues(reader.must(plain)))
				for _, change := range tc.changes {
					other.must(change)
				}
				require.Equal(t, ids(1), rowValues(reader.must(plain)), "a plain read keeps its snapshot")

				assert.ElementsMatch(t, tc.want, rowValues(reader.must(plain+" "+clause)))
				other.must("BEGIN")
				assert.ElementsMatch(t, tc.want, lockedIDs(t, other, 3), "exactly the returned rows are locked")
			})
		}
	}
}

// TestIndexEquality_RowThatStopsMatchingDuringTheWaitIsNotReturned changes the
// row between the lookup of its index entry and the grant of its lock.
func TestIndexEquality_RowThatStopsMatchingDuringTheWaitIsNotReturned(t *testing.T) {
	for _, index := range []string{"KEY k (v)", "UNIQUE KEY k (v)"} {
		for _, change := range []string{"UPDATE u SET v = 'z' WHERE id = 1", "DELETE FROM u WHERE id = 1"} {
			for _, clause := range lockClauses {
				t.Run(index+"/"+change+"/"+clause, func(t *testing.T) {
					h := newLockHarness(t)
					reader, holder := h.conn(t), h.conn(t)
					reader.must("CREATE TABLE u (id BIGINT PRIMARY KEY, v VARCHAR(16) NULL, " + index + ")")
					reader.must("INSERT INTO u VALUES (1,'a')")

					holder.must("BEGIN")
					holder.must("SELECT id FROM u WHERE id = 1 FOR UPDATE")
					holder.must(change)

					reader.must("BEGIN")
					var got []any
					done := make(chan error, 1)
					go func() {
						rows, err := reader.exec("SELECT v FROM u WHERE v = 'a' " + clause)
						got = rowValues(rows)
						done <- err
					}()
					blockedFor(t, done, 200*time.Millisecond, "the locking read")
					holder.must("COMMIT")
					require.NoError(t, awaitResult(t, done, "the locking read"))
					assert.Empty(t, got)
				})
			}
		}
	}
}

// TestIndexEquality_LockedRowKeepsItsState shows that once a transaction holds
// a row's lock, every indexed equality it runs sees the row as it was locked.
func TestIndexEquality_LockedRowKeepsItsState(t *testing.T) {
	setup := func(t *testing.T, index string) (reader, other *lockConn) {
		h := newLockHarness(t)
		reader, other = h.conn(t), h.conn(t)
		reader.must("CREATE TABLE u (id BIGINT PRIMARY KEY, b BIGINT NULL, v VARCHAR(16) NULL, " + index + ")")
		reader.must("INSERT INTO u (id, v) VALUES (1,'a'), (2,'b')")
		reader.must("BEGIN")
		reader.must("SELECT id FROM u WHERE id = 1")
		return reader, other
	}
	const (
		plain   = "SELECT id FROM u WHERE v = 'a'"
		locking = plain + " FOR UPDATE"
	)
	for _, index := range []string{"KEY k (v)", "UNIQUE KEY k (v)"} {
		t.Run(index+"/changed after the lock", func(t *testing.T) {
			reader, other := setup(t, index)
			require.Equal(t, ids(1), rowValues(reader.must(locking)))
			// An optimistic writer waits for no lock.
			other.must("UPDATE u SET v = 'z' WHERE id = 1")
			assert.Equal(t, ids(1), rowValues(reader.must(locking)))
			assert.Equal(t, ids(1), rowValues(reader.must(plain)))
		})
		t.Run(index+"/stopped matching before the lock", func(t *testing.T) {
			reader, other := setup(t, index)
			other.must("UPDATE u SET v = 'z' WHERE id = 1")
			require.Equal(t, []any{"z"}, rowValues(reader.must("SELECT v FROM u WHERE id = 1 FOR UPDATE")))
			assert.Empty(t, reader.must(plain))
			assert.Empty(t, reader.must(locking))
		})
		t.Run(index+"/started to match before the lock", func(t *testing.T) {
			reader, other := setup(t, index)
			other.must("DELETE FROM u WHERE id = 1")
			other.must("UPDATE u SET v = 'a' WHERE id = 2")
			require.Equal(t, ids(2), rowValues(reader.must(locking)))
			// The row 1 of the snapshot is not locked, so an UPDATE by the
			// same condition would write it; by id it writes row 2 alone.
			reader.must("UPDATE u SET b = 1 WHERE v = 'a' AND id = 2")
			reader.must("COMMIT")
			assert.Equal(t, ids(2), rowValues(other.must("SELECT id FROM u WHERE b = 1")))
		})
		t.Run(index+"/own write after the lock", func(t *testing.T) {
			reader, other := setup(t, index)
			other.must("UPDATE u SET b = 5 WHERE id = 1")
			require.Equal(t, ids(1), rowValues(reader.must(locking)))
			reader.must("UPDATE u SET v = 'q' WHERE id = 1")
			assert.Empty(t, reader.must(plain))
			assert.Empty(t, reader.must(locking))
			assert.Equal(t, ids(1), rowValues(reader.must("SELECT id FROM u WHERE v = 'q'")))
			reader.must("COMMIT")
		})
	}
}

// TestIndexEquality_PessimisticUpdateFindsCurrentRows shows that a pessimistic
// UPDATE by an indexed equality writes the rows that match now.
func TestIndexEquality_PessimisticUpdateFindsCurrentRows(t *testing.T) {
	h := newLockHarness(t)
	writer, other := h.conn(t), h.conn(t)
	writer.must("CREATE TABLE u (id BIGINT PRIMARY KEY, b BIGINT NULL, v VARCHAR(16) NULL, KEY k (v))")
	writer.must("INSERT INTO u VALUES (1,0,'a'), (2,0,'z'), (3,0,'a')")

	writer.must("SET qrdb_concurrency = 'pessimistic'")
	writer.must("BEGIN")
	writer.must("SELECT id FROM u")
	other.must("UPDATE u SET v = 'a' WHERE id = 2")
	other.must("UPDATE u SET v = 'z' WHERE id = 3")
	writer.must("UPDATE u SET b = 1 WHERE v = 'a'")
	writer.must("COMMIT")

	assert.Equal(t, ids(1, 2), rowValues(other.must("SELECT id FROM u WHERE b = 1 ORDER BY id")))
}

// TestIndexEquality_LockingReadAtWrittenReads shows that at the level that
// compares every key read, a locking read of a unique value is served from
// the current data and compared as read, and one that scans index entries is
// refused like a plain one.
func TestIndexEquality_LockingReadAtWrittenReads(t *testing.T) {
	setup := func(t *testing.T) (reader, other *lockConn) {
		h := newLockHarness(t)
		reader, other = h.conn(t), h.conn(t)
		reader.must("CREATE TABLE u (id BIGINT PRIMARY KEY, b BIGINT NULL, v VARCHAR(16) NULL, w BIGINT NULL, UNIQUE KEY k (v), KEY kw (w))")
		reader.must("INSERT INTO u VALUES (1,0,'a',1), (2,0,'b',1), (3,0,'c',1)")
		reader.must("SET qrdb_isolation = 'written+reads'")
		reader.must("BEGIN")
		reader.must("SELECT id FROM u WHERE id = 3")
		other.must("UPDATE u SET v = 'z' WHERE id = 1")
		return reader, other
	}
	const locking = "SELECT id FROM u WHERE v = 'a' FOR UPDATE"

	t.Run("current row commits", func(t *testing.T) {
		reader, other := setup(t)
		other.must("UPDATE u SET v = 'a' WHERE id = 2")
		require.Equal(t, ids(2), rowValues(reader.must(locking)))
		reader.must("UPDATE u SET b = 1 WHERE id = 2")
		reader.must("COMMIT")
		assert.Equal(t, ids(2), rowValues(other.must("SELECT id FROM u WHERE b = 1")))
	})
	t.Run("value taken after the read", func(t *testing.T) {
		reader, other := setup(t)
		require.Empty(t, reader.must(locking))
		other.must("INSERT INTO u VALUES (4,0,'a',1)")
		reader.must("UPDATE u SET b = 1 WHERE id = 3")
		_, err := reader.exec("COMMIT")
		requireSQLError(t, err, 1213)
	})
	t.Run("entry scan is refused", func(t *testing.T) {
		reader, _ := setup(t)
		for _, clause := range append([]string{""}, lockClauses...) {
			_, err := reader.exec("SELECT id FROM u WHERE w = 1 " + clause)
			requireRangeReadRefused(t, err)
		}
	})
}

// TestLockingScan_RefusedAtWrittenReads shows that a locking scan without an
// index is a range read like a plain one: inside a transaction at the level
// that compares every key read it is refused, and takes no lock. A read by key,
// a statement outside a transaction and the default level are served.
func TestLockingScan_RefusedAtWrittenReads(t *testing.T) {
	setup := func(t *testing.T, statements ...string) (c, other *lockConn) {
		h := newLockHarness(t)
		c, other = h.conn(t), h.conn(t)
		c.must("CREATE TABLE u (id BIGINT PRIMARY KEY, b BIGINT NULL)")
		c.must("INSERT INTO u VALUES (1,0), (2,0)")
		for _, statement := range statements {
			c.must(statement)
		}
		return c, other
	}
	const (
		level       = "SET qrdb_isolation = 'written+reads'"
		pessimistic = "SET qrdb_concurrency = 'pessimistic'"
	)

	for _, tc := range []struct{ name, mode, statement string }{
		{"plain", "SET qrdb_concurrency = 'optimistic'", "SELECT id FROM u WHERE b = 0"},
		{"FOR UPDATE", "SET qrdb_concurrency = 'optimistic'", "SELECT id FROM u WHERE b = 0 FOR UPDATE"},
		{"FOR SHARE", "SET qrdb_concurrency = 'optimistic'", "SELECT id FROM u WHERE b = 0 FOR SHARE"},
		{"pessimistic UPDATE", pessimistic, "UPDATE u SET b = 1 WHERE b = 0"},
		{"pessimistic DELETE", pessimistic, "DELETE FROM u WHERE b = 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, other := setup(t, level, tc.mode, "BEGIN")
			_, err := c.exec(tc.statement)
			requireRangeReadRefused(t, err)

			other.must("BEGIN")
			for _, id := range []string{"1", "2"} {
				other.must("SELECT id FROM u WHERE id = " + id + " FOR UPDATE NOWAIT")
			}
			other.must("ROLLBACK")

			require.Equal(t, ids(1), rowValues(c.must("SELECT id FROM u WHERE id = 1 FOR UPDATE")))
			c.must("COMMIT")
		})
	}
	for _, clause := range lockClauses {
		statement := "SELECT id FROM u WHERE b = 0 " + clause
		t.Run("outside a transaction/"+clause, func(t *testing.T) {
			c, _ := setup(t, level)
			assert.ElementsMatch(t, ids(1, 2), rowValues(c.must(statement)))
		})
		t.Run("default level/"+clause, func(t *testing.T) {
			c, _ := setup(t, "BEGIN")
			assert.ElementsMatch(t, ids(1, 2), rowValues(c.must(statement)))
			c.must("COMMIT")
		})
	}
}

// requireRangeReadRefused asserts err is the refusal of a range read.
func requireRangeReadRefused(t *testing.T, err error) {
	t.Helper()
	require.ErrorContains(t, err, "qrdb_isolation=written+reads")
}
