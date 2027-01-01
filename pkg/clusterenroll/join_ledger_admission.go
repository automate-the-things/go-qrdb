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

package clusterenroll

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// errAdmissionExpired refuses an admission whose certificate has no end or is
// past it: the record would vouch for nobody.
var errAdmissionExpired = errors.New("the end of the node's certificate is not in the future")

// recordedNumberError refuses a second replica number for a node. It unwraps
// to the *memberidentity.ConflictError that every contradiction of a
// recorded node is; that error's own text speaks of two identities, and here
// there is one.
type recordedNumberError struct {
	address  string
	recorded uint64
	conflict *memberidentity.ConflictError
}

// Error returns a human-readable description.
func (e *recordedNumberError) Error() string {
	return "clusterenroll: node " + e.address + " is recorded as replica " + strconv.FormatUint(e.recorded, 10) +
		", not " + strconv.FormatUint(e.conflict.ReplicaID, 10)
}

// Unwrap returns the conflict.
func (e *recordedNumberError) Unwrap() error { return e.conflict }

// recordedMarkError refuses an admission that says of a recorded node that it
// is a system node when the record says it is not, or the other way round. It
// unwraps to a *memberidentity.ConflictError for the reason
// recordedNumberError does.
type recordedMarkError struct {
	address  string
	recorded bool
	conflict *memberidentity.ConflictError
}

// Error returns a human-readable description.
func (e *recordedMarkError) Error() string {
	if e.recorded {
		return "clusterenroll: node " + e.address + " is recorded as a system node, and the admission does not say that it is one"
	}
	return "clusterenroll: node " + e.address + " is not recorded as a system node, and the admission says that it is one"
}

// Unwrap returns the conflict.
func (e *recordedMarkError) Unwrap() error { return e.conflict }

// opRestore is the operation of a *JoinTokenStoreError for a refused admission
// whose record could not be taken back: the record may stand.
const opRestore = "restore"

// RecordAdmission records a node whose certificate a layer above this package
// issued: the replica number and the member identity it was admitted with, the
// end of that certificate, and with systemNode whether the node is one of the
// system tenant's own. The caller has checked that its principal may say so.
// members is the system shard's committed membership.
//
// The first record of a number, an address or an identity stands. One that
// contradicts it, in the ledger or in members, is refused with
// *memberidentity.ConflictError or *memberidentity.AddressMismatchError,
// unless the recorded admission has lapsed or its member was removed. The same
// admission again changes nothing, except that a later certificate end is
// taken over.
//
// systemNode is part of what is repeated: an admission that says another value
// than the record is refused with *memberidentity.ConflictError, and
// SetSystemNode changes the value. Two admissions are no such repeat. One that
// does not say that the node is a system node, and brings a later certificate
// end for a committed member with the recorded identity, renews the member,
// which stays what it is recorded as. And a record that no admission made,
// which member add or the node itself wrote, takes the value from the first
// admission that says the node is a system node.
//
// A number or an identity the shard has removed is refused with
// memberidentity.ErrReplicaRemoved or memberidentity.ErrIdentityRemoved, a
// retired node with *RetiredJoinIdentityError, and one whose join is still in
// flight with *ExistingMemberError. A refused admission leaves the ledger as it
// was.
func (l *MemberLedger) RecordAdmission(ctx context.Context, replicaID uint64, addr, identity string, notAfter time.Time, systemNode bool, members *memberidentity.Membership) error {
	if err := l.validateAdmission(replicaID, addr, identity, notAfter); err != nil {
		return err
	}
	if err := checkAdmissionAgainstMembers(replicaID, addr, identity, members); err != nil {
		return err
	}
	for range ledgerAttempts {
		nodeURI, data, _, err := l.record(ctx, addr)
		if err != nil {
			return err
		}
		next, err := nextAdmission(nodeURI, data, replicaID, identity, notAfter, systemNode, members)
		if err != nil {
			return err
		}
		if err := checkLedgerClaims(ctx, l.store, nodeURI, shard.ShardKV, replicaID, ledgerClaims(replicaID, identity)); err != nil {
			return err
		}
		if next == nil {
			return claimLedgerMember(ctx, l.store, nodeURI, replicaID, identity)
		}
		// The record goes first: a claim stands only when its node's record
		// names it, so of two nodes admitted with one number at the same time
		// the second to claim it is refused.
		key := joinIdentityPrefix + nodeURI
		written, err := l.replace(ctx, key, data, next)
		if err != nil {
			return err
		}
		if !written {
			continue
		}
		if err := claimLedgerMember(ctx, l.store, nodeURI, replicaID, identity); err != nil {
			if restoreErr := l.restore(ctx, key, next, data); restoreErr != nil {
				return errors.Join(&JoinTokenStoreError{Op: opRestore, Detail: key, Err: restoreErr}, err)
			}
			return err
		}
		return nil
	}
	return &JoinTokenStoreError{Op: "compareandswap", Detail: joinIdentityPrefix + addr, Err: errLedgerContended}
}

// validateAdmission refuses an admission that names no node the ledger can
// vouch for.
func (l *MemberLedger) validateAdmission(replicaID uint64, addr, identity string, notAfter time.Time) error {
	if err := (spiffe.NodeIdentity{TrustDomain: l.trustDomain, NodeID: addr}).Validate(); err != nil {
		return &InvalidJoinIdentityError{Err: err}
	}
	if replicaID == 0 {
		return &InvalidJoinIdentityError{Err: memberidentity.ErrZeroReplicaID}
	}
	if !time.Now().Before(notAfter) {
		return &InvalidJoinIdentityError{Err: errAdmissionExpired}
	}
	return memberidentity.Validate(identity)
}

// checkAdmissionAgainstMembers refuses an admission that contradicts the
// system shard's committed membership, or names a number or an identity the
// shard has removed.
func checkAdmissionAgainstMembers(replicaID uint64, addr, identity string, members *memberidentity.Membership) error {
	if members == nil {
		return nil
	}
	if _, removed := members.Removed[replicaID]; removed {
		return memberidentity.ErrReplicaRemoved
	}
	for _, removed := range members.RemovedIdentities {
		if removed == identity {
			return memberidentity.ErrIdentityRemoved
		}
	}
	for _, roster := range []map[uint64]string{members.Nodes, members.Observers, members.Witnesses} {
		for id, at := range roster {
			committed := members.Identities[id]
			switch {
			case id != replicaID && at != addr && committed != identity:
				// Another member.
			case at != addr:
				return &memberidentity.AddressMismatchError{ShardID: shard.ShardKV, ReplicaID: id, Committed: at, Address: addr}
			case committed != "" && committed != identity:
				return &memberidentity.ConflictError{ShardID: shard.ShardKV, ReplicaID: id, Committed: committed, Override: identity}
			case id != replicaID:
				return numberConflict(addr, id, replicaID, committed, identity)
			}
		}
	}
	return nil
}

func numberConflict(addr string, recorded, replicaID uint64, committed, identity string) error {
	return &recordedNumberError{address: addr, recorded: recorded, conflict: &memberidentity.ConflictError{
		ShardID: shard.ShardKV, ReplicaID: replicaID, Committed: committed, Override: identity,
	}}
}

// nextAdmission is the record that replaces current when the node is admitted,
// or nil when current says the same already.
func nextAdmission(nodeURI string, current []byte, replicaID uint64, identity string, notAfter time.Time, systemNode bool, members *memberidentity.Membership) ([]byte, error) {
	fresh := admittedRecord{
		AdmittedAt: time.Now().UTC(), NotAfter: notAfter.UTC(), ReplicaID: replicaID, Identity: identity,
		SystemNode: systemNode || memberKeepsMark(current, identity, members),
	}
	switch classifyIdentityValue(current) {
	case identityAbsent:
		return encodeAdmittedRecord(fresh), nil
	case identityRetired:
		return nil, &RetiredJoinIdentityError{NodeURI: nodeURI}
	case identityPendingLive:
		return nil, &ExistingMemberError{NodeURI: nodeURI}
	}
	rec, ok := parseAdmitted(current)
	switch {
	case !ok:
		// A record this build cannot read fails closed.
		return nil, &ExistingMemberError{NodeURI: nodeURI}
	case rec.lapsed(), spentRecord(rec, members):
		return encodeAdmittedRecord(fresh), nil
	case rec.Identity != "" && rec.Identity != identity:
		return nil, &memberidentity.ConflictError{
			ShardID: shard.ShardKV, ReplicaID: replicaID, Committed: rec.Identity, Override: identity,
		}
	case rec.ReplicaID != 0 && rec.ReplicaID != replicaID:
		return nil, numberConflict(nodeAddress(nodeURI), rec.ReplicaID, replicaID, rec.Identity, identity)
	}
	later := fresh.NotAfter.After(rec.NotAfter)
	// fresh has the mark that a renewal keeps; only a later certificate renews.
	renewal := later && fresh.SystemNode && !systemNode
	unadmitted := rec.addedOnly() || rec.Identity == ""
	switch {
	case rec.SystemNode == systemNode, renewal:
	case systemNode && unadmitted:
		rec.SystemNode = true
	default:
		return nil, &recordedMarkError{address: nodeAddress(nodeURI), recorded: rec.SystemNode, conflict: &memberidentity.ConflictError{
			ShardID: shard.ShardKV, ReplicaID: replicaID, Committed: rec.Identity, Override: identity,
		}}
	}
	if rec.Identity == identity && rec.ReplicaID == replicaID && !later {
		return nil, nil
	}
	rec.ReplicaID, rec.Identity = replicaID, identity
	if later {
		// The serial belongs to the certificate that ended earlier.
		rec.NotAfter, rec.Serial = fresh.NotAfter, ""
	}
	return encodeAdmittedRecord(rec), nil
}

// restore puts previous, which is nil for an absent key, back in the place of
// written after the claims of an admission were refused. It does not depend on
// the caller's context, which may have ended.
func (l *MemberLedger) restore(ctx context.Context, key string, written, previous []byte) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), promoteReleaseTimeout)
	defer cancel()
	if previous != nil {
		_, err := l.replace(ctx, key, written, previous)
		return err
	}
	if _, err := l.store.CompareAndDelete(ctx, key, written); err != nil {
		return &JoinTokenStoreError{Op: "compareanddelete", Detail: key, Err: err}
	}
	return nil
}
