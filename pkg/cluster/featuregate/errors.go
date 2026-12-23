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

package featuregate

import (
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// UnsupportedFeatureError refuses to start a binary under a cluster, or on a
// data directory, that has activated a feature the binary does not
// implement. Starting would let it receive commands it cannot apply and
// diverge from its peers, or, for a data feature, serve a directory whose
// data it cannot read.
type UnsupportedFeatureError struct {
	Feature feature.Feature
}

// Error implements error.
func (e *UnsupportedFeatureError) Error() string {
	if tag, ok := dataFeatureTags[e.Feature]; ok {
		return "featuregate: this data directory or its cluster has activated feature " + string(e.Feature) +
			", which this binary was built without; run a binary built with the tag " + tag
	}
	return "featuregate: the cluster has activated feature " + string(e.Feature) +
		", which this binary does not implement; run a release that does"
}

// WithdrawActivatedError refuses a withdrawal of a feature whose activation
// has committed: the activated decision is the point past which rollback is
// refused (rolling-upgrades clause (4)).
type WithdrawActivatedError struct {
	Feature feature.Feature
}

func (e *WithdrawActivatedError) Error() string {
	return "featuregate: feature " + string(e.Feature) +
		" is activated cluster-wide; an activated feature cannot be withdrawn" +
		" (while it is not yet enabled, its round waits on a system-shard member that has not committed it:" +
		" restart that member on a binary with the feature, or remove it from the system shard)"
}

// UnknownFeatureError refuses a request naming a feature this binary does
// not gate.
type UnknownFeatureError struct {
	Feature feature.Feature
}

func (e *UnknownFeatureError) Error() string {
	return "featuregate: feature " + string(e.Feature) + " is not gated by this binary"
}

// UngatedError refuses a feature-gate operation on a host with no gate: one
// with no transport, whose every replica is this process and so runs one
// binary, which has no activation to decide or withdraw.
type UngatedError struct{}

// Error implements error.
func (e *UngatedError) Error() string {
	return "featuregate: this node runs no feature gate; a host with no transport runs one binary and gates no feature"
}

// ConfigError reports a Gate built or started without a required field.
type ConfigError struct {
	Field string
}

// Error implements error.
func (e *ConfigError) Error() string {
	return "featuregate: invalid configuration: " + e.Field
}

// StoreError reports that the gate could not read or write the system store.
type StoreError struct {
	Op  string
	Err error
}

// Error implements error.
func (e *StoreError) Error() string {
	return "featuregate: " + e.Op + ": " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *StoreError) Unwrap() error { return e.Err }

// NotAMemberError reports that the local node is not a member of the system
// shard, so it has no committed address to advertise.
// NotActivatedError reports that a wait for activation ended, with its
// context, before every named feature was activated. Missing names the
// features still inactive; Cause is the context's error.
type NotActivatedError struct {
	Missing []feature.Feature
	Cause   error
}

// Error implements error.
func (e *NotActivatedError) Error() string {
	names := make([]string, len(e.Missing))
	for i, f := range e.Missing {
		names[i] = string(f)
	}
	msg := "featuregate: features not activated: " + strings.Join(names, ", ")
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

// Unwrap returns the cause.
func (e *NotActivatedError) Unwrap() error { return e.Cause }

type NotAMemberError struct {
	ReplicaID uint64
	ShardID   uint64
}

// Error implements error.
func (e *NotAMemberError) Error() string {
	return "featuregate: replica " + strconv.FormatUint(e.ReplicaID, 10) +
		" is not a member of shard " + strconv.FormatUint(e.ShardID, 10)
}

// ClosedError refuses a bound system-shard addition proposed after the Gate
// closed: a closed gate can no longer fence the addition's outcome, so it
// claims no release intent and proposes nothing.
type ClosedError struct {
	ShardID uint64
}

// Error implements error.
func (e *ClosedError) Error() string {
	return "featuregate: gate closed; bound addition to shard " + strconv.FormatUint(e.ShardID, 10) + " refused"
}

// UnsupportedReplicaError refuses to add a replica of a group on a node that
// does not advertise a feature the group uses: go-quicraft would replay the
// group's log to it, and it would diverge on the first entry that uses the
// feature. A node that is not yet a member has no advertisement until its
// enrollment publishes one, so after activation it is refused until then.
type UnsupportedReplicaError struct {
	ShardID uint64
	Address string
	Feature feature.Feature
}

// Error implements error.
func (e *UnsupportedReplicaError) Error() string {
	return "featuregate: cannot add a replica of shard " + strconv.FormatUint(e.ShardID, 10) +
		" on " + e.Address + ": no live feature advertisement from that node names " + string(e.Feature) +
		", which the group uses; a joining node's advertisement is published by its enrollment, " +
		"a member's by its own gate -- enroll or upgrade the node first"
}

// UnknownMemberReleaseError is returned by AdmitReplica when a committed
// system-shard member has neither a live advertisement naming its release
// nor a recorded release, so the candidate's adjacency to it cannot be
// established.
type UnknownMemberReleaseError struct {
	ShardID   uint64
	ReplicaID uint64
	Address   string
}

// Error implements error.
func (e *UnknownMemberReleaseError) Error() string {
	return "feature gate: release of system-shard member " + strconv.FormatUint(e.ReplicaID, 10) +
		" at " + e.Address + " cannot be established"
}

// UnannouncedCandidateError is returned by AdmitReplica when a candidate for
// the system shard has no live advertisement at all, so neither its release
// nor its features can be read from the authoritative store. A joining
// node's advertisement is published by its enrollment.
type UnannouncedCandidateError struct {
	ShardID uint64
	Address string
}

// Error implements error.
func (e *UnannouncedCandidateError) Error() string {
	return "feature gate: no live advertisement from " + e.Address +
		" announces its release; a joining node's advertisement is published by its enrollment -- enroll the node first"
}

// UntoldCandidateError is returned by AdmitReplicaAt when the cluster has
// activated a feature and the candidate has neither recorded it in its
// ledger nor been told of it by its enrolment reply: an activation that
// committed after the reply. Admitted, the candidate could replay an entry
// that needs the feature before its gate writes its ledger. Enrolling it
// again tells it.
type UntoldCandidateError struct {
	ShardID uint64
	Address string
	Feature feature.Feature
}

// Error implements error.
func (e *UntoldCandidateError) Error() string {
	return "feature gate: candidate " + e.Address + " for shard " + strconv.FormatUint(e.ShardID, 10) +
		" was not told at enrolment that the cluster activated " + strconv.Quote(string(e.Feature)) + "; enroll it again"
}
