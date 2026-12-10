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

package placement

import (
	"errors"
	"sort"
	"strconv"
	"strings"
)

// ErrNodeRefused is the sentinel every *NodeRefusedError unwraps to when it
// carries no cause of its own; match a refusal with errors.As.
var ErrNodeRefused = errors.New("placement: node refused by the tenant's serving policy")

var (
	errNoAdmissionSeam = errors.New("no NodeAdmission seam is configured")
	errNoAttributeSeam = errors.New("no NodeAttributeSource seam is configured")
)

// NodeRefusal names why a serving policy refused a node.
type NodeRefusal string

const (
	// NodeRefusalNotInSet: a node-set policy does not name the node.
	NodeRefusalNotInSet NodeRefusal = "not in the tenant's node set"
	// NodeRefusalSelector: the node's attributes do not match the selector.
	NodeRefusalSelector NodeRefusal = "attributes do not match the tenant's selector"
	// NodeRefusalNoAttributes: the attribute source could not describe it.
	NodeRefusalNoAttributes NodeRefusal = "no attested attributes"
	// NodeRefusalNotAttested: the policy requires attestation the node lacks.
	NodeRefusalNotAttested NodeRefusal = "not attested"
	// NodeRefusalNotAdmitted: NodeAdmission does not admit the node now.
	NodeRefusalNotAdmitted NodeRefusal = "not admitted"
	// NodeRefusalNoPolicy: the tenant's policy could not be read.
	NodeRefusalNoPolicy NodeRefusal = "the tenant's serving policy could not be read"
)

// NodeRefusedError refuses a node a replica of a tenant's Raft group, or any
// delivery a member gets, because the tenant's serving policy does not admit
// it.
type NodeRefusedError struct {
	TenantID string
	NodeID   string
	Reason   NodeRefusal
	Err      error
}

// Error implements the error interface.
func (e *NodeRefusedError) Error() string {
	msg := "placement: node " + e.NodeID + " refused for tenant " + e.TenantID + ": " + string(e.Reason)
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the cause, or ErrNodeRefused when there is none.
func (e *NodeRefusedError) Unwrap() error {
	if e.Err != nil {
		return e.Err
	}
	return ErrNodeRefused
}

// Is matches ErrNodeRefused whatever the cause.
func (e *NodeRefusedError) Is(target error) bool { return target == ErrNodeRefused }

// SelectorMismatchError names the selector term or spread key a node failed.
type SelectorMismatchError struct {
	Key   string
	Value string
	Want  []string
}

// Error implements the error interface.
func (e *SelectorMismatchError) Error() string {
	if e.Value == "" {
		return "attribute " + e.Key + " is not set"
	}
	return "attribute " + e.Key + " is " + e.Value + ", want one of " + strings.Join(e.Want, ", ")
}

// UnknownNodeAddressError reports a candidate raft address no node id is
// known for; the serving-set filter refuses it rather than admit it unseen.
type UnknownNodeAddressError struct {
	RaftAddr string
}

// Error implements the error interface.
func (e *UnknownNodeAddressError) Error() string {
	return "no node is known at raft address " + e.RaftAddr
}

// SpreadError refuses a member set that does not spread evenly over the
// values of one of the policy's spread keys.
type SpreadError struct {
	TenantID string
	Key      string
	// Counts is the members per value of Key.
	Counts map[string]int
}

// Error implements the error interface.
func (e *SpreadError) Error() string {
	values := make([]string, 0, len(e.Counts))
	for v := range e.Counts {
		values = append(values, v)
	}
	sort.Strings(values)
	parts := make([]string, len(values))
	for i, v := range values {
		parts[i] = v + "=" + strconv.Itoa(e.Counts[v])
	}
	return "placement: tenant " + e.TenantID + "'s replicas are not spread over " + e.Key + " (" + strings.Join(parts, ", ") + ")"
}

// ServingPolicyInvalidError refuses a malformed serving policy.
type ServingPolicyInvalidError struct {
	TenantID string
	Field    string
	Reason   string
}

// Error implements the error interface.
func (e *ServingPolicyInvalidError) Error() string {
	return "placement: serving policy of tenant " + e.TenantID + ": " + e.Field + " " + e.Reason
}

// ServingPolicySchemeError refuses a serving policy whose signature scheme is
// outside the cluster's policy.
type ServingPolicySchemeError struct {
	TenantID string
	Scheme   string
	Allowed  []string
}

// Error implements the error interface.
func (e *ServingPolicySchemeError) Error() string {
	return "placement: serving policy of tenant " + e.TenantID + " is signed with scheme " + e.Scheme +
		", which the cluster's policy does not allow (allowed: " + strings.Join(e.Allowed, ", ") + ")"
}

// ServingPolicySignatureError refuses a serving policy whose signature does
// not verify against the tenant's signers.
type ServingPolicySignatureError struct {
	TenantID string
	Reason   string
	Err      error
}

// Error implements the error interface.
func (e *ServingPolicySignatureError) Error() string {
	msg := "placement: serving policy of tenant " + e.TenantID + ": " + e.Reason
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Unwrap returns the cause.
func (e *ServingPolicySignatureError) Unwrap() error { return e.Err }
