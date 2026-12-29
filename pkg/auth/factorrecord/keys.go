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

// Package factorrecord is the stored form of a user's authentication factors:
// the keys a factor is stored under, the factor-set record every membership
// change commits through, and the planning of the guarded batch that enrolls,
// retires or deletes one factor.
//
// A planner only reads. It returns the guards and writes of one attempt, and
// every decision in the plan is taken on the reads those guards name, so a
// caller that commits the batch commits the decision with it. When a guard is
// missed the caller plans again; it never reuses a plan or a set it holds.
//
// The keys carry no tenant segment: the tenant is the store the Reader reads.
package factorrecord

import (
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

const (
	primaryPrefix   = "__sys:auth/factors/"
	userPrefix      = "__sys:auth/users/"
	userIndexSuffix = "/factors/"
	lookupPrefix    = "__sys:auth/lookup/"
	setPrefix       = "__sys:auth/factorsets/"
)

// PrimaryKey returns the key of the AuthFactor record of factorID.
func PrimaryKey(factorID string) string {
	return primaryPrefix + factorID
}

// SetKey returns the key of userID's factor-set record.
func SetKey(userID uint64) string {
	return setPrefix + strconv.FormatUint(userID, 10)
}

// UserIndexPrefix returns the prefix of userID's index entries. The trailing
// slash makes it a clean range query.
func UserIndexPrefix(userID uint64) string {
	return userPrefix + strconv.FormatUint(userID, 10) + userIndexSuffix
}

// UserIndexKey returns the key of userID's index entry for factorID.
func UserIndexKey(userID uint64, factorID string) string {
	return UserIndexPrefix(userID) + factorID
}

// LookupKey returns the key of the (type, credential) index entry. The
// credential is the certificate digest for mtls and piv and the credential ID
// for fido2; it is hex-encoded to keep the key printable.
func LookupKey(t auth.AuthFactorType, cred []byte) string {
	return lookupPrefix + string(t) + "/" + auth.CredentialKeyHex(cred)
}

// IndexKeys returns the distinct index keys an enrollment writes for f: the
// user index, the credential lookup and, when f has one, the SPKI lookup.
func IndexKeys(f *auth.AuthFactor) []string {
	keys := []string{UserIndexKey(f.UserID, f.ID), LookupKey(f.Type, f.Credential)}
	if len(f.SPKICredential) > 0 {
		if spki := LookupKey(f.Type, f.SPKICredential); spki != keys[1] {
			keys = append(keys, spki)
		}
	}
	return keys
}
