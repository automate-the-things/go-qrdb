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

package tenant

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/internal/sealhook"
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"
)

// bootstrapRecordVersion is the format of the record this build writes and the
// only one it reads.
const bootstrapRecordVersion = 1

// bootstrapRecordLabel separates a bootstrap record's MAC from that of every
// other record authenticated under the same key.
const bootstrapRecordLabel = "qrdb/tenant/bootstrap-record"

// firstBarrierEpoch is the epoch of a tenant's first init statement.
const firstBarrierEpoch = 1

// bootstrapRecord is what a node keeps, readable while the tenant is sealed,
// about the tenant's key on this node. It lies beside the sealed key and is
// authenticated under that key, so it cannot be altered, and no other node's
// record passes for this one. pkg/seal stores it, and checks it on every
// unseal before the barrier serves.
type bootstrapRecord struct {
	// Version is the record's format.
	Version int `json:"version"`

	// KeyDigest is the SHA-256 digest of the sealed key the record lies
	// beside.
	KeyDigest []byte `json:"key_digest"`

	// Verifier is the tenant's credential verifier, empty while the node
	// holds none.
	Verifier []byte `json:"credential_verifier,omitempty"`

	// Epoch is the epoch of the tenant's credential the key is sealed with.
	Epoch uint64 `json:"epoch"`

	// MAC authenticates every field above, for this tenant.
	MAC []byte `json:"mac"`
}

// message returns what r's MAC is made over: every other field and the
// tenant's ID, each with its length.
func (r *bootstrapRecord) message(tenantID string) []byte {
	var m []byte
	field := func(v []byte) {
		m = binary.BigEndian.AppendUint64(m, uint64(len(v)))
		m = append(m, v...)
	}
	field([]byte(bootstrapRecordLabel))
	field([]byte(strconv.Itoa(r.Version)))
	field([]byte(tenantID))
	field(r.KeyDigest)
	field(r.Verifier)
	m = binary.BigEndian.AppendUint64(m, r.Epoch)
	return m
}

// errBootstrapRecord* are the reasons a record is refused for.
var (
	errBootstrapRecordMalformed = errors.New("the record is malformed")
	errBootstrapRecordVersion   = errors.New("the record's format version is not known to this build")
	errBootstrapRecordMAC       = errors.New("the record is not authentic under this node's key")
	errBootstrapRecordDigest    = errors.New("the record names another sealed key")
)

// BootstrapRecordMismatchError is returned when a tenant's bootstrap record
// on this node does not match the key the node has just opened: the record or
// the sealed key was altered, or came from another node. The tenant is sealed
// again on this node and stays so until an operator restores the node's own
// record and key. It is 503 on REST and UNAVAILABLE elsewhere: the tenant's
// other nodes still serve it.
type BootstrapRecordMismatchError struct {
	TenantID string
	// Err says what did not match.
	Err error
}

func (e *BootstrapRecordMismatchError) Error() string {
	msg := "tenant: bootstrap record of " + strconv.Quote(e.TenantID) + " does not match its key on this node"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns what did not match.
func (e *BootstrapRecordMismatchError) Unwrap() error { return e.Err }

// bootstrapRecordKeeper makes and checks the records of a service's tenants.
type bootstrapRecordKeeper struct {
	// book says which epoch a tenant was initialized at; nil on a node that
	// claims no init statements.
	book BarrierInitBook
}

var _ sealhook.BootstrapRecordKeeper = bootstrapRecordKeeper{}

// New returns the encoded record of tenantID's sealed key. A re-wrap keeps the
// epoch and the verifier of the record it replaces.
func (k bootstrapRecordKeeper) New(ctx context.Context, tenantID string, prev []byte, prevMAC sealhook.RecordMAC, digest []byte, mac sealhook.RecordMAC) ([]byte, error) {
	r := bootstrapRecord{Version: bootstrapRecordVersion, KeyDigest: digest}
	if prev != nil {
		old, err := openBootstrapRecord(tenantID, prev, prevMAC)
		if err != nil {
			return nil, err
		}
		r.Epoch, r.Verifier = old.Epoch, old.Verifier
	} else {
		epoch, err := k.initEpoch(ctx, tenantID)
		if err != nil {
			return nil, err
		}
		r.Epoch = epoch
	}
	sum, err := mac(r.message(tenantID))
	if err != nil {
		return nil, fmt.Errorf("tenant: authenticate the bootstrap record of %q: %w", tenantID, err)
	}
	r.MAC = sum
	return json.Marshal(&r)
}

// Check refuses a record that is not authentic under mac, or that names
// another sealed key than digest does, with a *BootstrapRecordMismatchError.
func (bootstrapRecordKeeper) Check(tenantID string, record, digest []byte, mac sealhook.RecordMAC) error {
	r, err := openBootstrapRecord(tenantID, record, mac)
	if err != nil {
		return err
	}
	if !bytes.Equal(r.KeyDigest, digest) {
		return &BootstrapRecordMismatchError{TenantID: tenantID, Err: errBootstrapRecordDigest}
	}
	return nil
}

// initEpoch returns the epoch of tenantID's init statement, and the first
// epoch for a barrier that has none.
func (k bootstrapRecordKeeper) initEpoch(ctx context.Context, tenantID string) (uint64, error) {
	if k.book == nil {
		return firstBarrierEpoch, nil
	}
	terms, found, err := k.book.TenantInit(ctx, tenantID)
	if err != nil {
		return 0, fmt.Errorf("tenant: read the init epoch of %q: %w", tenantID, err)
	}
	if !found || terms.Epoch == 0 {
		return firstBarrierEpoch, nil
	}
	return terms.Epoch, nil
}

// openBootstrapRecord decodes raw and returns it once its MAC verifies.
func openBootstrapRecord(tenantID string, raw []byte, mac sealhook.RecordMAC) (*bootstrapRecord, error) {
	refuse := func(cause error) error {
		return &BootstrapRecordMismatchError{TenantID: tenantID, Err: cause}
	}
	var r bootstrapRecord
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return nil, refuse(fmt.Errorf("%w: %w", errBootstrapRecordMalformed, err))
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, refuse(errBootstrapRecordMalformed)
	}
	if r.Version != bootstrapRecordVersion {
		return nil, refuse(fmt.Errorf("%w: %d", errBootstrapRecordVersion, r.Version))
	}
	if len(r.KeyDigest) != sha256.Size || r.Epoch == 0 {
		return nil, refuse(errBootstrapRecordMalformed)
	}
	want, err := mac(r.message(tenantID))
	if errors.Is(err, quicraftseal.ErrNoRootKeyAvailable) {
		// A no-encryption barrier has no key and no record: this one belongs
		// to a key that is no longer here.
		return nil, refuse(fmt.Errorf("%w: %w", errBootstrapRecordMAC, err))
	}
	if err != nil {
		return nil, fmt.Errorf("tenant: authenticate the bootstrap record of %q: %w", tenantID, err)
	}
	if !hmac.Equal(want, r.MAC) {
		return nil, refuse(errBootstrapRecordMAC)
	}
	return &r, nil
}
