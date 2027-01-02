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

// Package joinadvertise implements clusterenroll.FeatureAdvertiser: a
// signing member publishing a pre-membership feature advertisement for a
// node it just issued a leaf to, so the operator's member add can admit it
// once a cluster feature has activated, even though the node itself is not
// running yet and cannot advertise for itself. The record is leased where
// the state machine has leases and a plain KV record where it has none.
//
// It is its own package, rather than living in pkg/clusterenroll (which
// defines the FeatureAdvertiser interface it implements) or
// pkg/server/lifecycle (which composes the Noise_NK join listener), because
// pkg/service already imports pkg/clusterenroll -- so clusterenroll cannot
// import service.LeaseServicer/service.MVCCKVServicer back -- and
// pkg/server/lifecycle imports pkg/server, so pkg/server cannot import
// lifecycle back either. Both composers (pkg/server/lifecycle's Noise_NK
// listener and pkg/server's REST /v1/enroll/join route) need the identical
// implementation, so it lives one level below both.
//
// It imports neither pkg/cluster nor the feature gate, since an embedded
// client imports it to wait to be added (internal/nodeintro): the composers
// hand New the gate's names and functions, and WithMembers the membership.
package joinadvertise

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// DefaultTTL bounds how long a pre-membership feature advertisement stays
// live before it must be renewed by the waiting node's next introduction, be
// replaced by the node's own advertisement (once it is a member and running)
// or lapse. It matches the operator's usual window to run member add after a
// join, for a node that is not started before it is added, and is short
// enough that an add that never happens does not leave a permanent, unused
// record behind.
const DefaultTTL = 15 * time.Minute

// Advertiser implements clusterenroll.FeatureAdvertiser over a node's own
// lease and MVCC-protocol KV surfaces -- the same two primitives
// pkg/cluster.Advertiser uses from the SDK side, called directly here
// because the signing member already holds them with no SDK round-trip to
// itself needed.
//
// When the state machine refuses the lease grant or the leased write as an
// operation it was not built for (a *service.CapabilityUnsupportedError, as
// the "memory" and "disk" state machines return), it writes the record with
// a plain KV Put instead. The fallback is chosen by that refusal, not by
// which services are wired: production always wires both lease and MVCC
// services, whatever the state machine type.
//
// Each call writes one record (never a keepalive loop): at the join, and at
// every introduction of a node that waits to be added. A new call for the same
// node moves the record to its own lease, so it stays live as long as the node
// introduces itself and lapses after that.
//
// The record is marked provisional, and a call replaces only the record it
// read: one marked provisional, or an unmarked one whose replica number no
// committed membership names. A member that runs keeps the advertisement it
// wrote, and the lease it is attached to, however late a call for its number
// arrives.
type Advertiser struct {
	lease service.LeaseServicer
	mvcc  service.MVCCKVServicer
	kv    KVWriter
	txn   service.TransactionServicer
	ttl   time.Duration

	// supported, prefix, activated, recorded and told are the feature gate's
	// part of the record and of the enrolment reply (New).
	supported []string
	prefix    string
	activated func(ctx context.Context, kv keyLister) ([]feature.Feature, error)
	recorded  func(ctx context.Context, kv keyLister) ([]feature.Feature, error)
	told      func(ctx context.Context, kv keyPutter, replicaID uint64, features []feature.Feature) error

	// members reads the system shard's committed membership (WithMembers);
	// nil reads none.
	members func(ctx context.Context) (*memberidentity.Membership, error)
}

// keyLister is the store the feature gate's records are listed from. It is an
// alias, as featuregate.ActivationLister is, so a function over either is a
// function over both.
type keyLister = interface {
	ListAll(ctx context.Context, prefix string) ([]string, error)
}

// keyPutter is the store a told activation is recorded in, an alias as
// featuregate.TellKV is.
type keyPutter = interface {
	Put(ctx context.Context, key string, value []byte) error
}

// KVWriter is the plain KV write an Advertiser falls back to when the state
// machine refuses the leased write with a *service.CapabilityUnsupportedError
// (or when no lease and MVCC services are wired at all).
type KVWriter interface {
	Put(ctx context.Context, key string, value []byte) error
}

// New returns an Advertiser that writes a leased record when leaseSvc and
// mvcc are both set, and keeps kv as its fallback: if the state machine
// refuses the lease grant or the leased write with a
// *service.CapabilityUnsupportedError (it was not built with leases or MVCC,
// as on "memory"/"disk" state machines), the same record is written with
// kv.Put and no lease, which the joined member deletes once its release is
// recorded (featuregate.Gate.StartAdmission). Any other lease or write error
// is returned as is, with no fallback. When either of leaseSvc or mvcc is nil
// it returns an Advertiser that writes with kv.Put only. It returns nil only
// when kv is nil as well. A nil
// *Advertiser is intentionally NOT assigned to a
// clusterenroll.FeatureAdvertiser variable by callers (that would produce a
// non-nil interface wrapping a nil pointer); callers check New's result
// before assigning, so HandleJoinRequest sees a true nil interface and skips
// advertising silently, exactly as when none was configured at all.
//
// txn is the transaction service of the store mvcc writes to: the leased write
// is conditional on the record it replaces only through it, and a caller whose
// nodes advertise themselves in the same store passes it. Without one the
// record is checked before the write and not within it. The plain write is
// conditional when kv has the conditional writes of a service.KVServicer.
//
// The rest is the feature gate's, and all of it is required: supported are the
// feature names of this binary (featuregate.SupportedNames), prefix is where
// advertisements are kept (featuregate.AdvertisementPrefix), and activated,
// recorded and told read and write the gate's ledgers
// (featuregate.ActivatedFeatures, featuregate.RecordedFeatures and
// featuregate.RecordTold).
func New(leaseSvc service.LeaseServicer, mvcc service.MVCCKVServicer, kv KVWriter,
	supported []string, prefix string,
	activated, recorded func(ctx context.Context, kv keyLister) ([]feature.Feature, error),
	told func(ctx context.Context, kv keyPutter, replicaID uint64, features []feature.Feature) error,
	txn ...service.TransactionServicer,
) *Advertiser {
	a := &Advertiser{kv: kv, supported: supported, prefix: prefix, activated: activated, recorded: recorded, told: told}
	if leaseSvc != nil && mvcc != nil {
		a.lease, a.mvcc, a.ttl = leaseSvc, mvcc, DefaultTTL
		if len(txn) != 0 {
			a.txn = txn[0]
		}
		return a
	}
	if kv != nil {
		return a
	}
	return nil
}

// WithMembers makes the Advertiser read the system shard's committed
// membership with members, so the signing member can name its members to the
// node it signs for (SystemMembers). It returns a.
func (a *Advertiser) WithMembers(members func(ctx context.Context) (*memberidentity.Membership, error)) *Advertiser {
	a.members = members
	return a
}

// SystemMembers implements clusterenroll.MemberSource with the reader
// WithMembers gave. Without one it returns nil: no membership is known, and a
// joiner is then told of no member.
func (a *Advertiser) SystemMembers(ctx context.Context) (*memberidentity.Membership, error) {
	if a.members == nil {
		return nil, nil
	}
	return a.members(ctx)
}

var _ clusterenroll.MemberSource = (*Advertiser)(nil)

// AdvertiseJoiner implements clusterenroll.FeatureAdvertiser. features is
// filtered to the names of this binary's own features (New's supported) --
// an unknown name is dropped, never trusted onto the wire of the
// advertisement record -- so the result is bounded by that fixed set
// regardless of how many names the joiner claimed. A running member's own
// record stays as it is, and the call succeeds: the member is advertised.
func (a *Advertiser) AdvertiseJoiner(ctx context.Context, replicaID uint64, raftAddress string, features []string, releaseVersion string) error {
	filtered := make([]string, 0, len(features))
	for _, f := range features {
		if slices.Contains(a.supported, f) {
			filtered = append(filtered, f)
		}
	}

	data, err := json.Marshal(provisionalRecord{
		NodeID: replicaID, Address: raftAddress, Features: filtered, ReleaseVersion: releaseVersion, Provisional: true,
	})
	if err != nil {
		return &EncodeError{Err: err}
	}

	key := a.prefix + strconv.FormatUint(replicaID, 10)
	if a.lease == nil {
		return a.putUnleased(ctx, replicaID, key, data)
	}
	granted, err := a.lease.Grant(ctx, int64(a.ttl.Seconds()))
	if err != nil {
		if a.refusedByStateMachine(err) {
			return a.putUnleased(ctx, replicaID, key, data)
		}
		return &LeaseError{Err: err}
	}
	written, err := a.writeProvisional(ctx, replicaID, key, a.mvcc.Get, func(ctx context.Context, replaced []byte) (bool, error) {
		return a.putLeased(ctx, key, data, replaced, granted.ID)
	})
	if !written {
		_ = a.lease.Revoke(ctx, granted.ID)
	}
	if err != nil {
		if a.refusedByStateMachine(err) {
			return a.putUnleased(ctx, replicaID, key, data)
		}
		return &WriteError{Err: err}
	}
	return nil
}

// provisionalRecord is the advertisement an Advertiser writes for a node that
// does not advertise itself yet. The mark keeps its bytes apart from every
// record a running node writes, so a write that compares the value it replaces
// never takes one for the other. A reader of advertisements decodes the other
// fields as a cluster.Member and ignores the mark.
type provisionalRecord struct {
	NodeID         uint64   `json:"node_id"`
	Address        string   `json:"address"`
	Features       []string `json:"features,omitempty"`
	ReleaseVersion string   `json:"release_version,omitempty"`
	Provisional    bool     `json:"provisional"`
}

// isProvisional reports whether data is a record an Advertiser wrote.
func isProvisional(data []byte) bool {
	var record provisionalRecord
	return json.Unmarshal(data, &record) == nil && record.Provisional
}

// writeAttempts bounds how often one call reads the record again after another
// writer changed it. The caller calls again: a join retries, and a waiting
// node introduces itself again.
const writeAttempts = 4

// errRecordChanges reports that the record changed between the read and the
// write in every attempt.
var errRecordChanges = errors.New("joinadvertise: the record keeps changing")

// writeProvisional writes the record of a node that does not advertise itself
// yet, and reports whether it did. put writes it where the key still holds
// replaced, nil for no record, and reports whether it did; get reads the key.
// The record a member wrote for itself is left as it is: false, and no error.
//
// The membership is read after the record it is about. A node that is added
// and starts in between writes another record, which put does not replace.
func (a *Advertiser) writeProvisional(ctx context.Context, replicaID uint64, key string,
	get func(ctx context.Context, key string) ([]byte, error),
	put func(ctx context.Context, replaced []byte) (bool, error),
) (bool, error) {
	for range writeAttempts {
		if written, err := put(ctx, nil); written || err != nil {
			return written, err
		}
		current, err := get(ctx, key)
		var absent *service.KeyNotFoundError
		if errors.As(err, &absent) {
			continue
		}
		if err != nil {
			return false, err
		}
		if !isProvisional(current) {
			members, err := a.SystemMembers(ctx)
			if err != nil {
				return false, err
			}
			if isMember(members, replicaID) {
				return false, nil
			}
		}
		if current == nil {
			current = []byte{}
		}
		if written, err := put(ctx, current); written || err != nil {
			return written, err
		}
	}
	return false, errRecordChanges
}

// isMember reports whether the membership, nil when none is known, names a
// replica as a voter, an observer or a witness.
func isMember(m *memberidentity.Membership, replicaID uint64) bool {
	if m == nil {
		return false
	}
	for _, replicas := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		if _, ok := replicas[replicaID]; ok {
			return true
		}
	}
	return false
}

// putLeased writes the record under the lease where the key still holds
// replaced, nil for no record, and reports whether it did. The conditions are
// the ones every state machine with leases evaluates, with or without
// revisions.
func (a *Advertiser) putLeased(ctx context.Context, key string, data, replaced []byte, leaseID int64) (bool, error) {
	if a.txn == nil {
		return a.putLeasedUnguarded(ctx, key, data, replaced, leaseID)
	}
	k := []byte(key)
	compares := []service.Compare{{Key: k, Target: service.CompareVersion, Result: service.CompareEqual, Version: 0}}
	if replaced != nil {
		compares = []service.Compare{
			{Key: k, Target: service.CompareVersion, Result: service.CompareGreater, Version: 0},
			{Key: k, Target: service.CompareValue, Result: service.CompareEqual, Value: replaced},
		}
	}
	resp, err := a.txn.Execute(ctx, compares, []service.Op{{Type: service.OpPut, Key: k, Value: data, LeaseID: leaseID}}, nil)
	if err != nil {
		return false, err
	}
	return resp.Succeeded, nil
}

// putLeasedUnguarded is putLeased without a transaction service: it reads
// whether the key holds a record, and writes.
func (a *Advertiser) putLeasedUnguarded(ctx context.Context, key string, data, replaced []byte, leaseID int64) (bool, error) {
	if replaced == nil {
		_, err := a.mvcc.Get(ctx, key)
		if err == nil {
			return false, nil
		}
		var absent *service.KeyNotFoundError
		if !errors.As(err, &absent) {
			return false, err
		}
	}
	if _, err := a.mvcc.PutWithLease(ctx, key, data, leaseID); err != nil {
		return false, err
	}
	return true, nil
}

// ErrNoActivationReader reports an Advertiser whose store cannot list the
// cluster's activations, so the enrolment it serves withholds the leaf.
var ErrNoActivationReader = errors.New("joinadvertise: the store cannot list cluster activations")

// ActivatedFeatures lists the features the cluster has activated, for the
// enrolment reply (clusterenroll.ActivationSource): the joiner records them
// in its activation ledger before its first replay.
func (a *Advertiser) ActivatedFeatures(ctx context.Context) ([]string, error) {
	lister := a.ledgerLister()
	if lister == nil {
		return nil, ErrNoActivationReader
	}
	features, err := a.activated(ctx, lister)
	if err != nil {
		return nil, err
	}
	return featureNames(features), nil
}

// ledgerLister is the store the activation and ledger keys are read from:
// the plain KV the feature gate itself writes them through (svc.KV, leased
// or admission-only), so a member whose state machine has no MVCC store
// still reads them. The MVCC service is used only where no listing KV was
// wired.
func (a *Advertiser) ledgerLister() keyLister {
	if l, ok := a.kv.(keyLister); ok {
		return l
	}
	if a.mvcc != nil {
		return a.mvcc
	}
	return nil
}

func featureNames(features []feature.Feature) []string {
	names := make([]string, 0, len(features))
	for _, f := range features {
		names = append(names, string(f))
	}
	return names
}

// RecordedFeatures returns the features any node has recorded in its ledger
// ahead of their activation (featuregate.RecordedFeatures), read from the
// same store ActivatedFeatures reads. The enrolling member tells a joiner
// of those it supports, closing the window in which an activation decided
// before the joiner's advertisement committed lands after its reply.
func (a *Advertiser) RecordedFeatures(ctx context.Context) ([]string, error) {
	lister := a.ledgerLister()
	if lister == nil {
		return nil, ErrNoActivationReader
	}
	features, err := a.recorded(ctx, lister)
	if err != nil {
		return nil, err
	}
	return featureNames(features), nil
}

// RecordTold records that the joiner with replicaID was told the cluster
// had activated features (clusterenroll.ActivationSource): written before
// the enrolment reply, so member add (featuregate.Gate.AdmitReplicaAt)
// refuses a joiner whose reply predates an activation.
func (a *Advertiser) RecordTold(ctx context.Context, replicaID uint64, activated []string) error {
	if len(activated) == 0 {
		return nil
	}
	features := make([]feature.Feature, 0, len(activated))
	for _, name := range activated {
		features = append(features, feature.Feature(name))
	}
	// The told ledger goes where member add reads it: the plain KV the
	// feature gate uses (see ledgerLister).
	var kv keyPutter
	switch {
	case a.kv != nil:
		kv = a.kv
	case a.mvcc != nil:
		kv = a.mvcc
	default:
		return &WriteError{Err: ErrNoActivationReader}
	}
	return a.told(ctx, kv, replicaID, features)
}

// refusedByStateMachine reports whether err is the state machine's refusal
// of an operation it was not built for and a plain KV fallback is wired.
func (a *Advertiser) refusedByStateMachine(err error) bool {
	var unsupported *service.CapabilityUnsupportedError
	return a.kv != nil && errors.As(err, &unsupported)
}

// conditionalKV is the part of a service.KVServicer the plain write replaces
// only the record it read through.
type conditionalKV interface {
	Get(ctx context.Context, key string) ([]byte, error)
	PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error)
	CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error)
}

// putUnleased writes the record with a plain KV write and no lease.
func (a *Advertiser) putUnleased(ctx context.Context, replicaID uint64, key string, data []byte) error {
	var err error
	if kv, ok := a.kv.(conditionalKV); ok {
		_, err = a.writeProvisional(ctx, replicaID, key, kv.Get, func(ctx context.Context, replaced []byte) (bool, error) {
			if replaced == nil {
				return kv.PutIfAbsent(ctx, key, data)
			}
			return kv.CompareAndSwap(ctx, key, replaced, data)
		})
	} else {
		err = a.kv.Put(ctx, key, data)
	}
	if err != nil {
		return &WriteError{Err: err}
	}
	return nil
}

// EncodeError wraps a failure encoding the advertisement record.
type EncodeError struct{ Err error }

// Error returns a human-readable description.
func (e *EncodeError) Error() string {
	return "joinadvertise: encode advertisement: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *EncodeError) Unwrap() error { return e.Err }

// LeaseError wraps a failure granting the advertisement's lease.
type LeaseError struct{ Err error }

// Error returns a human-readable description.
func (e *LeaseError) Error() string {
	return "joinadvertise: grant advertisement lease: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *LeaseError) Unwrap() error { return e.Err }

// WriteError wraps a failure writing the advertisement record.
type WriteError struct{ Err error }

// Error returns a human-readable description.
func (e *WriteError) Error() string {
	return "joinadvertise: write advertisement: " + e.Err.Error()
}

// Unwrap returns the underlying error.
func (e *WriteError) Unwrap() error { return e.Err }
