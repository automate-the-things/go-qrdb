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

// Package raftlog reads what the Raft log a node left on disk says about its
// shard, before the host opens that log. qrdbd and the embedded node
// (sdk/go/node) both use it, so they answer alike.
package raftlog

import (
	"errors"
	"os"

	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/proto"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// readBatch bounds the payload bytes NamesOtherMembers holds at once.
const readBatch = 4 << 20

// NamesOtherMembers reports whether the Raft log a node left in cfg.Dir gives
// the shard a member besides replicaID: a voter, a witness or a non-voting
// member. It reads the membership the replica was started with, the one its
// latest snapshot carries, and every change its log holds after that snapshot.
//
// A change the log does not know to be committed counts only when it adds a
// member. The member it adds may hold it already, and a member it removes still
// votes on it, so the shard may need either one to go on. A node that never ran
// has no log and so no other member.
//
// It opens the log as the host does, so a log written in the other at-rest
// format is refused here as the host would refuse it, and closes it again
// before the host opens it.
func NamesOtherMembers(cfg database.RaftWALConfig, shardID, replicaID uint64) (_ bool, err error) {
	if _, err := os.Stat(cfg.Dir); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	wal, err := database.NewRaftWAL(cfg)
	if err != nil {
		return false, err
	}
	var log logdb.LogDB = wal.Multiplex
	if wal.Multiplex == nil {
		if log, err = database.OpenWAL(cfg.Dir); err != nil {
			return false, err
		}
	}
	defer func() {
		if closeErr := log.Close(); err == nil {
			err = closeErr
		}
	}()
	return namesOtherMembers(log, shardID, replicaID)
}

func namesOtherMembers(log logdb.LogDB, shardID, replicaID uint64) (bool, error) {
	boot, _, err := log.GetBootstrap(shardID, replicaID)
	if err != nil {
		return false, err
	}
	members := memberSet{}
	members.add(boot.Addresses)

	snapshot, err := log.GetSnapshot(shardID, replicaID)
	switch {
	case err == nil:
		clear(members)
		members.add(snapshot.Membership.Addresses, snapshot.Membership.Observers, snapshot.Membership.Witnesses)
	case !errors.Is(err, logdb.ErrNoSnapshot):
		return false, err
	}

	// A snapshot holds only what its shard committed.
	state, _, err := log.ReadState(shardID, replicaID)
	if err != nil && !errors.Is(err, logdb.ErrNoState) {
		return false, err
	}
	committed := max(state.Commit, snapshot.Index)

	first, length, err := log.EntryRange(shardID, replicaID)
	if err != nil {
		return false, err
	}
	var entries []logdb.Entry
	for next, end := max(first, snapshot.Index+1), first+length; next < end; next += uint64(len(entries)) {
		entries, _, err = log.IterateEntries(entries[:0], 0, shardID, replicaID, next, end, readBatch)
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			if err := members.apply(entry, entry.Index <= committed); err != nil {
				return false, err
			}
		}
	}
	delete(members, replicaID)
	return len(members) != 0, nil
}

// memberSet holds the replica IDs that may be members of a shard.
type memberSet map[uint64]bool

func (m memberSet) add(roles ...map[uint64]string) {
	for _, role := range roles {
		for id := range role {
			m[id] = true
		}
	}
}

// apply applies the membership change entry holds, if any. One that is not
// known to be committed takes no member away.
func (m memberSet) apply(entry logdb.Entry, committed bool) error {
	switch entry.Type & proto.EntryTypeMask {
	case proto.EntryInitialMembership:
		var initial proto.Membership
		if _, err := initial.UnmarshalFrom(entry.Cmd); err != nil {
			return err
		}
		if committed {
			clear(m)
		}
		m.add(initial.Addresses, initial.Observers, initial.Witnesses)
	case proto.EntryConfigChange:
		var change proto.ConfigChange
		if _, err := change.UnmarshalFrom(entry.Cmd); err != nil {
			return err
		}
		switch change.Type {
		case proto.AddNode, proto.AddNonVoting, proto.AddWitness:
			m[change.ReplicaID] = true
		case proto.RemoveNode:
			if committed {
				delete(m, change.ReplicaID)
			}
		}
	}
	return nil
}
