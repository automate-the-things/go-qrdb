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

package placementpolicy

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// The reasons a policy is refused beyond the signer chain's, whose reasons
// (barrierinit.ReasonWrongSigner and the rest) a PolicyError carries as they
// are. The values are stable: they reach the caller in the error text.
const (
	// ReasonAlgorithmRefused: the policy's signature algorithm is not in the
	// cluster's allowed list.
	ReasonAlgorithmRefused barrierinit.Reason = "signature algorithm outside the cluster's policy"
	// ReasonAlgorithmMismatch: the policy's signature algorithm is not the one
	// its signing key signs with.
	ReasonAlgorithmMismatch barrierinit.Reason = "signature algorithm does not match the signer key"
	// ReasonCertificateNotValidNow: a new policy's signer certificate is not
	// valid at the time the book accepts it (Trust.At, or now): expired, or
	// not yet valid, though it was at the policy's self-stated issue time.
	ReasonCertificateNotValidNow barrierinit.Reason = "signer certificate not valid at acceptance"
)

// PolicyError is returned when a policy is refused: by Sign, ForSigner,
// Attach, Verify, Parse, Book.Claim and Book.Advance.
type PolicyError struct {
	Tenant string
	Epoch  uint64
	Reason barrierinit.Reason
	// Err is the underlying parse or chain failure, when there is one.
	Err error
}

func (e *PolicyError) Error() string {
	msg := "placementpolicy: policy for tenant " + e.Tenant + " epoch " + strconv.FormatUint(e.Epoch, 10) + ": " + string(e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *PolicyError) Unwrap() error { return e.Err }

// PolicyExistsError is returned by Book.Claim when another policy already
// holds the tenant's first epoch.
type PolicyExistsError struct {
	Tenant string
}

func (e *PolicyExistsError) Error() string {
	return "placementpolicy: tenant " + e.Tenant + " already has a placement policy"
}

// EpochConflictError is returned when a policy's epoch is not the one after
// the tenant's current epoch: Claim of an epoch other than 1, an Advance that
// skips, repeats or rewinds an epoch, or one that lost a race.
type EpochConflictError struct {
	Tenant string
	// Epoch is the policy's epoch.
	Epoch uint64
	// Current is the tenant's recorded epoch, 0 when it has no policy.
	Current uint64
}

func (e *EpochConflictError) Error() string {
	return "placementpolicy: tenant " + e.Tenant + " is at policy epoch " + strconv.FormatUint(e.Current, 10) +
		"; policy for epoch " + strconv.FormatUint(e.Epoch, 10) + " does not follow it"
}

// CorruptRecordError is returned when a stored policy record does not decode,
// or decodes to a policy for another tenant.
type CorruptRecordError struct {
	Key string
	// Reason says what is wrong with a record that decoded.
	Reason string
	// Err is the decode failure, when the record did not decode.
	Err error
}

func (e *CorruptRecordError) Error() string {
	msg := "placementpolicy: policy record " + e.Key + " is corrupt"
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *CorruptRecordError) Unwrap() error { return e.Err }

// StoreError wraps a failure of the underlying KV.
type StoreError struct {
	Op  string
	Err error
}

func (e *StoreError) Error() string {
	return "placementpolicy: " + e.Op + ": " + e.Err.Error()
}

func (e *StoreError) Unwrap() error { return e.Err }
