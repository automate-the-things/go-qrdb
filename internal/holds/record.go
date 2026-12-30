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

// Package holds is the one hold mechanism for every kind of target
// (docs/SPEC.md, row holds). A hold is a replicated record that says "this
// source holds this target, for this reason" (Record), kept in the system
// tenant's store (Store). The embedder registers the kinds of target and the
// sources, each with who may act as it and the reasons it may give (Registry);
// this package names none of them. A source places a hold and lifts its own,
// and each call is audited (Service). Record and Store check only that a record
// is well formed: who may place or lift a hold, and for which reason, is
// checked by Service.
package holds

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// KeyPrefix is the prefix every hold record lives under, in the system
// tenant's store. A record's key is
// KeyPrefix + <kind> + "/" + <target> + "/" + <source>, each part escaped
// (ID.Key).
const KeyPrefix = kvstore.ReservedPrefixSystem + "holds/"

// maxReferenceLen bounds a reference, in bytes: it is replicated to every
// member and repeated in both audit records of the call.
const maxReferenceLen = 1024

// Reason is the code of why a source holds a target: a name in the form of a
// kind's, not free text. Each source registers its own
// (Registry.RegisterSource); this package defines none.
type Reason string

// ID names one hold: the kind of target, the target and the source that holds
// it. One source holds one target at most once, so the three are the record's
// key.
type ID struct {
	// Kind is the kind of target, as the embedder names it.
	Kind string `json:"kind"`
	// Target is the held target's identifier within its kind.
	Target string `json:"target"`
	// Source is what placed the hold and may lift it.
	Source string `json:"source"`
}

// Record is one hold.
type Record struct {
	ID
	// Reason is why the source holds the target. Encode and Decode check its
	// form; that the source registered it is checked by Service.Place.
	Reason Reason `json:"reason"`
	// Reference is text of the source's own beside the reason, such as a
	// ticket, or empty. It is at most 1024 bytes and is never interpreted.
	Reference string `json:"reference,omitempty"`
	// RequestedBy is who asked the source for the hold: the subject of the
	// calling identity.
	RequestedBy string `json:"requested_by"`
	// RequestedByTenant is the tenant of that identity.
	RequestedByTenant string `json:"requested_by_tenant"`
	// PlacedAt is when the hold was placed.
	PlacedAt time.Time `json:"placed_at"`
}

// Key returns the key of the hold's record. Each part is escaped, so a "/"
// inside one cannot move the record under another kind, target or source. It
// returns *InvalidFieldError for a part that is empty or is not UTF-8.
func (id ID) Key() (string, error) {
	prefix, err := TargetPrefix(id.Kind, id.Target)
	if err != nil {
		return "", err
	}
	if err := checkField("source", id.Source); err != nil {
		return "", err
	}
	return prefix + url.PathEscape(id.Source), nil
}

// TargetPrefix returns the prefix of the records of every hold on target, and
// of no other target's.
func TargetPrefix(kind, target string) (string, error) {
	if err := checkField("kind", kind); err != nil {
		return "", err
	}
	if err := checkField("target", target); err != nil {
		return "", err
	}
	return KeyPrefix + url.PathEscape(kind) + "/" + url.PathEscape(target) + "/", nil
}

// ParseKey returns the hold key names. It accepts only a key that ID.Key
// returns, and refuses any other with *MalformedKeyError.
func ParseKey(key string) (ID, error) {
	rest, ok := strings.CutPrefix(key, KeyPrefix)
	if !ok {
		return ID{}, &MalformedKeyError{Key: key}
	}
	parts := strings.Split(rest, "/")
	if len(parts) != 3 {
		return ID{}, &MalformedKeyError{Key: key}
	}
	for i, part := range parts {
		plain, err := url.PathUnescape(part)
		if err != nil {
			return ID{}, &MalformedKeyError{Key: key, Err: err}
		}
		parts[i] = plain
	}
	id := ID{Kind: parts[0], Target: parts[1], Source: parts[2]}
	// A part has several escaped spellings and only one of them is a key.
	canonical, err := id.Key()
	if err != nil {
		return ID{}, &MalformedKeyError{Key: key, Err: err}
	}
	if canonical != key {
		return ID{}, &MalformedKeyError{Key: key}
	}
	return id, nil
}

// Encode returns the hold's key and stored value. It returns
// *InvalidFieldError when a field other than the reference is missing, and
// when one is malformed.
func (r Record) Encode() (key string, value []byte, err error) {
	key, err = r.Key()
	if err != nil {
		return "", nil, err
	}
	if err := r.check(); err != nil {
		return "", nil, err
	}
	r.PlacedAt = r.PlacedAt.UTC()
	value, err = json.Marshal(r)
	if err != nil {
		return "", nil, &MalformedRecordError{Key: key, Err: err}
	}
	return key, value, nil
}

// Decode returns the hold stored as value under key. A value that is not
// exactly one record, that carries a field this build does not know, or that
// names another hold than its key does is refused with *MalformedRecordError:
// a hold that cannot be read must not pass for no hold.
func Decode(key string, value []byte) (Record, error) {
	id, err := ParseKey(key)
	if err != nil {
		return Record{}, err
	}
	// The JSON decoder would replace the bytes that are not UTF-8.
	if !utf8.Valid(value) {
		return Record{}, &MalformedRecordError{Key: key, Err: errNotUTF8}
	}
	var r Record
	dec := json.NewDecoder(bytes.NewReader(value))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return Record{}, &MalformedRecordError{Key: key, Err: err}
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Record{}, &MalformedRecordError{Key: key, Err: errTrailingData}
	}
	if r.ID != id {
		return Record{}, &MalformedRecordError{Key: key, Err: errKeyMismatch}
	}
	if err := r.check(); err != nil {
		return Record{}, &MalformedRecordError{Key: key, Err: err}
	}
	return r, nil
}

// check checks every field that is not part of the key.
func (r Record) check() error {
	if !validRegisteredName(string(r.Reason)) {
		return &InvalidFieldError{Field: "reason"}
	}
	if len(r.Reference) > maxReferenceLen || !utf8.ValidString(r.Reference) {
		return &InvalidFieldError{Field: "reference"}
	}
	if err := checkField("requested_by", r.RequestedBy); err != nil {
		return err
	}
	if err := checkField("requested_by_tenant", r.RequestedByTenant); err != nil {
		return err
	}
	if r.PlacedAt.IsZero() {
		return &InvalidFieldError{Field: "placed_at"}
	}
	return nil
}

// checkField refuses an empty value, and one that is not UTF-8: JSON would
// store it changed, and the record would no longer name what its key names.
func checkField(name, value string) error {
	if value == "" || !utf8.ValidString(value) {
		return &InvalidFieldError{Field: name}
	}
	return nil
}

var (
	errNotUTF8      = errors.New("not UTF-8 text")
	errTrailingData = errors.New("data after the record")
	errKeyMismatch  = errors.New("the record names another hold than its key")
)

// InvalidFieldError reports a field of a hold that is empty or is not UTF-8, a
// reason that has not the form of one, or a reference that is too long.
type InvalidFieldError struct {
	// Field is the field's stored name.
	Field string
}

func (e *InvalidFieldError) Error() string {
	return "holds: " + e.Field + " is missing, malformed or too long"
}

// MalformedKeyError reports a key that no hold has.
type MalformedKeyError struct {
	Key string
	// Err is the cause, or nil.
	Err error
}

func (e *MalformedKeyError) Error() string {
	msg := "holds: malformed key " + e.Key
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *MalformedKeyError) Unwrap() error { return e.Err }

// MalformedRecordError reports a value that is not the record of its key.
type MalformedRecordError struct {
	Key string
	Err error
}

func (e *MalformedRecordError) Error() string {
	return "holds: malformed record " + e.Key + ": " + e.Err.Error()
}

func (e *MalformedRecordError) Unwrap() error { return e.Err }
