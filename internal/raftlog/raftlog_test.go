// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raftlog

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

const (
	testShard   = 1
	testReplica = 1
)

func membershipEntry(t *testing.T, ids ...uint64) logdb.Entry {
	t.Helper()
	membership := proto.Membership{Addresses: map[uint64]string{}}
	for _, id := range ids {
		membership.Addresses[id] = "127.0.0.1:63001"
	}
	cmd := make([]byte, membership.Size())
	n, err := membership.MarshalTo(cmd)
	require.NoError(t, err)
	return logdb.Entry{Type: proto.EntryInitialMembership, Cmd: cmd[:n]}
}

func changeEntry(t *testing.T, kind, id uint64) logdb.Entry {
	t.Helper()
	change := proto.ConfigChange{Type: kind, ReplicaID: id, Address: "127.0.0.1:63001"}
	cmd := make([]byte, change.Size())
	n, err := change.MarshalTo(cmd)
	require.NoError(t, err)
	return logdb.Entry{Type: proto.EntryConfigChange, Cmd: cmd[:n]}
}

// TestNamesOtherMembers: a member is counted from the entry that adds it, and
// until the entry that removes it is known to be committed.
func TestNamesOtherMembers(t *testing.T) {
	founded := membershipEntry(t, testReplica)
	pair := membershipEntry(t, testReplica, 2)
	voter := changeEntry(t, proto.AddNode, 2)
	observer := changeEntry(t, proto.AddNonVoting, 2)
	witness := changeEntry(t, proto.AddWitness, 2)
	remove := changeEntry(t, proto.RemoveNode, 2)
	pairSnapshot := &logdb.Snapshot{Index: 1, Term: 1, Membership: logdb.Membership{
		Addresses: map[uint64]string{testReplica: "127.0.0.1:63001"},
		Observers: map[uint64]string{2: "127.0.0.1:63002"},
	}}

	for _, tc := range []struct {
		name     string
		snapshot *logdb.Snapshot
		entries  []logdb.Entry
		commit   uint64
		want     bool
	}{
		{"founded alone", nil, []logdb.Entry{founded}, 1, false},
		{"founded alone, nothing committed", nil, []logdb.Entry{founded}, 0, false},
		{"founded with another", nil, []logdb.Entry{pair}, 1, true},
		{"voter added", nil, []logdb.Entry{founded, voter}, 2, true},
		{"observer added", nil, []logdb.Entry{founded, observer}, 2, true},
		{"witness added", nil, []logdb.Entry{founded, witness}, 2, true},
		{"addition not committed", nil, []logdb.Entry{founded, voter}, 1, true},
		{"removal committed", nil, []logdb.Entry{founded, voter, remove}, 3, false},
		{"removal not committed", nil, []logdb.Entry{founded, voter, remove}, 2, true},
		{"removal of a founding member not committed", nil, []logdb.Entry{pair, remove}, 1, true},
		{"founding entry not committed clears nothing", nil, []logdb.Entry{voter, founded}, 1, true},
		{"member behind a snapshot", pairSnapshot, nil, 1, true},
		{"removal after a snapshot committed", pairSnapshot, []logdb.Entry{{}, remove}, 2, false},
		{"removal after a snapshot not committed", pairSnapshot, []logdb.Entry{{}, remove}, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "wal")
			log, err := database.OpenWAL(dir)
			require.NoError(t, err)
			require.NoError(t, log.SaveBootstrap(testShard, testReplica, logdb.Bootstrap{
				Addresses: map[uint64]string{testReplica: "127.0.0.1:63001"},
			}))
			update := logdb.Update{ShardID: testShard, ReplicaID: testReplica, State: logdb.State{Term: 1, Vote: testReplica, Commit: tc.commit}}
			for i, entry := range tc.entries {
				entry.Index, entry.Term = uint64(i)+1, 1
				update.Entries = append(update.Entries, entry)
			}
			require.NoError(t, log.SaveState([]logdb.Update{update}))
			if tc.snapshot != nil {
				require.NoError(t, log.SaveSnapshot(testShard, testReplica, *tc.snapshot))
			}
			require.NoError(t, log.Close())

			got, err := NamesOtherMembers(database.RaftWALConfig{Dir: dir, UnmarkedFormat: database.WALFormatPlaintext}, testShard, testReplica)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestNamesOtherMembers_NoLog: a node that never ran has no other member, and
// asking creates no log.
func TestNamesOtherMembers_NoLog(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "wal")
	got, err := NamesOtherMembers(database.RaftWALConfig{Dir: dir, UnmarkedFormat: database.WALFormatPlaintext}, testShard, testReplica)
	require.NoError(t, err)
	require.False(t, got)
	require.NoDirExists(t, dir)
}

// faultyLog fails the read named by fail and answers the others from the log.
type faultyLog struct {
	logdb.LogDB
	fail string
}

var errRead = errors.New("read failed")

func (l faultyLog) GetBootstrap(shardID, replicaID uint64) (logdb.Bootstrap, bool, error) {
	if l.fail == "bootstrap" {
		return logdb.Bootstrap{}, false, errRead
	}
	return l.LogDB.GetBootstrap(shardID, replicaID)
}

func (l faultyLog) GetSnapshot(shardID, replicaID uint64) (logdb.Snapshot, error) {
	if l.fail == "snapshot" {
		return logdb.Snapshot{}, errRead
	}
	return l.LogDB.GetSnapshot(shardID, replicaID)
}

func (l faultyLog) ReadState(shardID, replicaID uint64) (logdb.State, logdb.Membership, error) {
	if l.fail == "state" {
		return logdb.State{}, logdb.Membership{}, errRead
	}
	return l.LogDB.ReadState(shardID, replicaID)
}

func (l faultyLog) EntryRange(shardID, replicaID uint64) (uint64, uint64, error) {
	if l.fail == "range" {
		return 0, 0, errRead
	}
	return l.LogDB.EntryRange(shardID, replicaID)
}

func (l faultyLog) IterateEntries(entries []logdb.Entry, size, shardID, replicaID, low, high, maxSize uint64) ([]logdb.Entry, uint64, error) {
	if l.fail == "entries" {
		return nil, 0, errRead
	}
	return l.LogDB.IterateEntries(entries, size, shardID, replicaID, low, high, maxSize)
}

// openLog returns a log that holds entries, all committed.
func openLog(t *testing.T, entries ...logdb.Entry) logdb.LogDB {
	t.Helper()
	log, err := database.OpenWAL(filepath.Join(t.TempDir(), "wal"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, log.Close()) })
	require.NoError(t, log.SaveBootstrap(testShard, testReplica, logdb.Bootstrap{
		Addresses: map[uint64]string{testReplica: "127.0.0.1:63001"},
	}))
	update := logdb.Update{ShardID: testShard, ReplicaID: testReplica, State: logdb.State{Term: 1, Vote: testReplica, Commit: uint64(len(entries))}}
	for i, entry := range entries {
		entry.Index, entry.Term = uint64(i)+1, 1
		update.Entries = append(update.Entries, entry)
	}
	require.NoError(t, log.SaveState([]logdb.Update{update}))
	return log
}

// TestNamesOtherMembers_FailedReadIsReported: a log that cannot be read does
// not pass for one that names no other member.
func TestNamesOtherMembers_FailedReadIsReported(t *testing.T) {
	log := openLog(t, membershipEntry(t, testReplica))
	for _, read := range []string{"bootstrap", "snapshot", "state", "range", "entries"} {
		t.Run(read, func(t *testing.T) {
			_, err := namesOtherMembers(faultyLog{LogDB: log, fail: read}, testShard, testReplica)
			require.ErrorIs(t, err, errRead)
		})
	}
}

// TestNamesOtherMembers_UndecodableEntryIsReported: so does a membership entry
// that cannot be decoded.
func TestNamesOtherMembers_UndecodableEntryIsReported(t *testing.T) {
	for name, entry := range map[string]logdb.Entry{
		"founding membership": {Type: proto.EntryInitialMembership, Cmd: []byte{0xff}},
		"membership change":   {Type: proto.EntryConfigChange, Cmd: []byte{0xff}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := namesOtherMembers(openLog(t, entry), testShard, testReplica)
			require.Error(t, err)
		})
	}
}
