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

package secret

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
)

// ProcessResult summarises the outcome of a ConfigProcessor walk.
type ProcessResult struct {
	// Resolved is the count of fields successfully resolved in place, counting
	// both plain string fields and protected SecretValue targets.
	Resolved int

	// Unresolved contains the dot-notation field paths (e.g.
	// "Database.Password") that still hold a known-scheme secret URI after
	// the walk because resolution failed or was skipped.
	Unresolved []string

	// ProtectedUnresolved contains the dot-notation paths of protected
	// SecretValue targets the walk reached but did not resolve, for any reason:
	// the target held nothing resolvable, the walk could not write to it, or
	// the resolver failed. It is always a subset of Unresolved.
	//
	// Process returns ErrUnresolvedSecretURI whenever it is non-empty, with or
	// without WithFailClosed. A field that asked for protection and did not get
	// it is an error by construction, not a diagnostic to be opted into.
	ProtectedUnresolved []string

	// PlaintextSkipped contains the dot-notation paths of plain string fields
	// that held a resolvable reference but were deliberately left alone
	// because WithNoPlaintextStrings is active. It is always a subset of
	// Unresolved — the reference really is still sitting in the field — and is
	// reported separately so a consumer can inventory exactly which fields
	// still need converting to a protected SecretValue target.
	PlaintextSkipped []string

	// Errors records every error encountered during the walk. Processing
	// continues after individual errors so the caller sees the full picture
	// before deciding how to react.
	Errors []error

	// Outcomes holds one entry for every field the walk met that held a
	// secret reference, in walk order: the field's path, whether it resolved
	// and, when it failed, that field's own error. Every path counted in
	// Resolved has a ReferenceResolved outcome and every path in Unresolved
	// that held a reference has a ReferenceFailed or ReferenceSkipped one. A
	// protected target that held no reference — nothing, an inline
	// "literal://" secret, or a bare or unclaimed value — fails closed in
	// Unresolved, ProtectedUnresolved and Errors but has no outcome.
	// No outcome carries a value or a resolved secret.
	Outcomes []ReferenceOutcome
}

// ReferenceState is what became of one secret reference during a walk.
type ReferenceState int

const (
	// ReferenceResolved means the reference was resolved into its field.
	ReferenceResolved ReferenceState = iota + 1
	// ReferenceFailed means resolving the reference was attempted or required
	// and did not succeed; the outcome's Err says why.
	ReferenceFailed
	// ReferenceSkipped means the processor deliberately left the reference in
	// place without fetching it: a plain string field under
	// WithNoPlaintextStrings, or a string the walk cannot write to, such as
	// the dynamic value of an `any` field or a map[string]any value. Nothing
	// failed, so the outcome has no Err.
	ReferenceSkipped
)

// ReferenceOutcome reports what ConfigProcessor.Process did with the secret
// reference held by one field. It names the field and its state only: it never
// carries the reference's resolved value.
type ReferenceOutcome struct {
	// Path is the dot-notation path of the field (e.g. "Database.Password",
	// "Extra[#0]"), as used in ProcessResult.Unresolved except that a map
	// entry is named by its position, "[#n]", and never by its key: a
	// configuration may key a map by a token, and an outcome is safe to log or
	// serialize. n counts from 0 over the map's keys sorted by their dynamic type,
	// then by value (numbers numerically, strings lexically, pointers and
	// channels by identity, structs and arrays field by field), so the same map
	// yields the same path on
	// every walk.
	Path string

	// State is what became of the reference.
	State ReferenceState

	// Err is the error for this field when State is ReferenceFailed, and nil
	// otherwise. It is safe to log or serialize: an error the walker raises
	// itself (an *UnresolvableTargetError, *UnwritableTargetError or
	// *ResolvedReadError) appears as recorded with its path spelled as Path
	// is, while a resolver's failure
	// appears as a *ResolutionFailedError naming the resolver's scheme and
	// wrapping only the category of the failure — an *InvalidSecretURIError
	// for a malformed reference, a *SecretNotFoundError for a missing secret,
	// the context's error, or else a backend failure — with neither the
	// reference, the secret's name nor the resolver's own error, which may hold
	// credential material. The original error stays in ProcessResult.Errors.
	Err error
}

// addOutcome appends one field's outcome to the result.
func (r *ProcessResult) addOutcome(path walkPath, state ReferenceState, err error) {
	r.Outcomes = append(r.Outcomes, ReferenceOutcome{Path: path.outcome, State: state, Err: outcomeError(err, path.outcome)})
}

// walkPath is the path of the value the walk is at, in two spellings. full
// names a map entry by its key and is what Unresolved, ProtectedUnresolved,
// PlaintextSkipped and Errors record, as they always have. outcome names a map
// entry by its position instead, "[#n]", and is what a ReferenceOutcome
// carries: a configuration may key a map by a token, and an outcome is a
// report a caller logs or serializes, so a key never appears in it.
//
// unwritable marks a value held inside the value of a map entry that cannot
// be written back (see processMap): a struct value and its fields, which the
// walk can read but never store. A field inherits it from its struct, and an
// interface's dynamic value from the interface, since a non-pointer dynamic
// value is never addressable and so stays in the entry's own storage. A
// pointer's target, slice element or map entry does not, since each is
// reached by reference or decides for itself.
type walkPath struct {
	full       string
	outcome    string
	unwritable bool
}

// field returns the path of the struct field name below w.
func (w walkPath) field(name string) walkPath {
	if w.full == "" {
		return walkPath{full: name, outcome: name, unwritable: w.unwritable}
	}
	return walkPath{full: w.full + "." + name, outcome: w.outcome + "." + name, unwritable: w.unwritable}
}

// byReference returns w for a pointer's target, the only value the walk
// reaches by reference: it no longer sits in an unwritable map entry's own
// storage. An interface's dynamic value is not reached by reference and keeps
// w as it is.
func (w walkPath) byReference() walkPath {
	w.unwritable = false
	return w
}

// index returns the path of slice element i below w.
func (w walkPath) index(i int) walkPath {
	return walkPath{full: fmt.Sprintf("%s[%d]", w.full, i), outcome: fmt.Sprintf("%s[%d]", w.outcome, i)}
}

// entry returns the path of the map entry under key below w: the key itself
// in full, and in outcome only ord, the key's position in sortedMapEntries.
func (w walkPath) entry(key reflect.Value, ord int) walkPath {
	return walkPath{full: fmt.Sprintf("%s[%v]", w.full, key.Interface()), outcome: fmt.Sprintf("%s[#%d]", w.outcome, ord)}
}

// mapEntry is one key and its value, taken together from a map iteration, so a
// value is never looked up again by a key that may not equal itself.
type mapEntry struct {
	key reflect.Value
	val reflect.Value
}

// sortedMapEntries returns the entries of map v in a deterministic order of
// their keys (see compareMapKeys), so a map entry's position, and with it its
// outcome path, is the same on every walk of the same map. Each value is the
// one iterated with its key, so an entry whose key does not equal itself (a
// NaN) keeps its value.
func sortedMapEntries(v reflect.Value) []mapEntry {
	entries := make([]mapEntry, 0, v.Len())
	iter := v.MapRange()
	for iter.Next() {
		entries = append(entries, mapEntry{key: iter.Key(), val: iter.Value()})
	}
	slices.SortStableFunc(entries, compareMapEntries)
	return entries
}

// compareMapEntries orders two entries of one map by their keys. Keys that
// compare equal are NaNs with the same bits, which a map holds as distinct
// entries; no two distinct reflexive keys compare equal (see compareMapKeys).
// Entries under NaN keys are ordered by their values, compared the same
// shallow way as keys (see compareShallow). Such an entry is never written
// back (its key cannot find it again), and the shallow comparison never
// follows a pointer, a slice, a map or any other reference into what
// resolution fills in, so the order it gives is the same before and after a
// walk. It never formats a value either, so a value that reaches itself (a
// map holding itself) is compared by address and never recursed into.
func compareMapEntries(a, b mapEntry) int {
	if c := compareMapKeys(a.key, b.key); c != 0 {
		return c
	}
	return compareShallow(a.val, b.val)
}

// mapKeyIsReflexive reports whether map key k equals itself, so the entry can
// be looked up and written back under it. A key does not when it is or holds
// a NaN: a float or complex NaN, or one inside an interface, struct or array.
func mapKeyIsReflexive(k reflect.Value) bool {
	switch k.Kind() {
	case reflect.Interface:
		return k.IsNil() || mapKeyIsReflexive(k.Elem())
	case reflect.Float32, reflect.Float64:
		return !math.IsNaN(k.Float())
	case reflect.Complex64, reflect.Complex128:
		c := k.Complex()
		return !math.IsNaN(real(c)) && !math.IsNaN(imag(c))
	case reflect.Struct:
		for i := 0; i < k.NumField(); i++ {
			if !mapKeyIsReflexive(k.Field(i)) {
				return false
			}
		}
	case reflect.Array:
		for i := 0; i < k.Len(); i++ {
			if !mapKeyIsReflexive(k.Index(i)) {
				return false
			}
		}
	}
	return true
}

// compareMapKeys orders two keys of one map: first by the key's dynamic type
// (see compareTypes), then by compareSameTypeKeys. It never formats a key, so
// two distinct keys that format alike (the int 1 and the string "1" of a
// map[any], or two pointers to equal structs) still compare unequal, and it
// compares the whole key, however deep, so two distinct keys that equal
// themselves never compare equal. Only NaNs with the same bits do (see
// compareMapEntries).
//
// The comparison terminates without a depth bound. A map key's type is
// comparable, so it holds no map, slice or function, and the only kinds
// through which a key can reach itself are pointers, channels and unsafe
// pointers, which compareSameTypeKeys compares by address and never follows.
// Structs, arrays and interfaces hold their contents by value, so recursing
// through them descends a finite tree.
func compareMapKeys(a, b reflect.Value) int {
	return compareShallow(a, b)
}

// compareShallow orders two values of one static type by their dynamic type
// (see compareTypes) and then by compareSameTypeKeys. Two values of distinct
// types that compareTypes cannot tell apart (same-named types declared inside
// two functions, with one shape) are compared by their contents the same way,
// and only when the whole of both values, nested interfaces included, is equal
// too by the address of their type descriptors (see compareTypeIdentities).
// It never follows a reference, so it terminates on any value (see
// compareMapKeys).
func compareShallow(a, b reflect.Value) int {
	if c := compareKeyContents(a, b); c != 0 {
		return c
	}
	return compareTypeIdentities(a, b)
}

// compareKeyContents orders two values by their dynamic type (see
// compareTypes) and then by compareSameTypeKeys, at every depth, and never
// by the address of a type descriptor: two values whose same-named types
// compareTypes cannot tell apart, anywhere inside them, compare equal here
// only when every part of them does.
func compareKeyContents(a, b reflect.Value) int {
	a, b = dynamicMapKey(a), dynamicMapKey(b)
	if c := compareTypes(a, b); c != 0 {
		return c
	}
	if !a.IsValid() {
		return 0 // both are the nil interface
	}
	return compareSameTypeKeys(a, b)
}

// compareTypeIdentities breaks the tie between two values compareKeyContents
// found equal: it walks them in the same order, through the dynamic values of
// interfaces and the fields and elements of structs and arrays, and orders
// them by the address of the first pair of type descriptors that differ. It
// runs only after the whole of both values compared equal, so the build's
// layout of type descriptors never decides between two keys that differ in
// any part.
func compareTypeIdentities(a, b reflect.Value) int {
	a, b = dynamicMapKey(a), dynamicMapKey(b)
	if !a.IsValid() || !b.IsValid() {
		return 0
	}
	if a.Type() != b.Type() {
		return cmp.Compare(typeIdentity(a.Type()), typeIdentity(b.Type()))
	}
	switch a.Kind() {
	case reflect.Struct:
		for i := 0; i < a.NumField(); i++ {
			if c := compareTypeIdentities(a.Field(i), b.Field(i)); c != 0 {
				return c
			}
		}
	case reflect.Array:
		for i := 0; i < a.Len(); i++ {
			if c := compareTypeIdentities(a.Index(i), b.Index(i)); c != 0 {
				return c
			}
		}
	}
	return 0
}

// compareTypes orders the dynamic types of a and b by package path and name
// first, then, for two distinct types that share both (types declared inside
// two functions), by their shape (see compareTypeShapes). It never looks at an
// address, so the order it gives, and with it an outcome's position, is the
// same in every build and every process. Two types it returns 0 for have one
// kind tree, so compareSameTypeKeys can compare their values field by field.
func compareTypes(a, b reflect.Value) int {
	if c := strings.Compare(mapKeyTypeName(a), mapKeyTypeName(b)); c != 0 {
		return c
	}
	if !a.IsValid() || !b.IsValid() {
		return 0
	}
	return compareTypeShapes(a.Type(), b.Type())
}

// compareTypeShapes orders two types by what a value of each holds: the
// package path and name, the kind, and for a struct its fields in declaration
// order (name, package path of an unexported name, embedding, tag and the
// field's own type, compared the same way), for an array its length and
// element type. A pointer, channel, map, slice, function or interface is
// compared by its name alone, since compareSameTypeKeys never follows one, so
// the recursion only descends values held in place and always terminates.
func compareTypeShapes(a, b reflect.Type) int {
	if a == b {
		return 0
	}
	if c := strings.Compare(a.PkgPath()+" "+a.String(), b.PkgPath()+" "+b.String()); c != 0 {
		return c
	}
	if c := cmp.Compare(a.Kind(), b.Kind()); c != 0 {
		return c
	}
	switch a.Kind() {
	case reflect.Struct:
		if c := cmp.Compare(a.NumField(), b.NumField()); c != 0 {
			return c
		}
		for i := 0; i < a.NumField(); i++ {
			fa, fb := a.Field(i), b.Field(i)
			if c := strings.Compare(fa.PkgPath+" "+fa.Name, fb.PkgPath+" "+fb.Name); c != 0 {
				return c
			}
			if fa.Anonymous != fb.Anonymous {
				if fb.Anonymous {
					return -1
				}
				return 1
			}
			if c := strings.Compare(string(fa.Tag), string(fb.Tag)); c != 0 {
				return c
			}
			if c := compareTypeShapes(fa.Type, fb.Type); c != 0 {
				return c
			}
		}
	case reflect.Array:
		if c := cmp.Compare(a.Len(), b.Len()); c != 0 {
			return c
		}
		return compareTypeShapes(a.Elem(), b.Elem())
	}
	return 0
}

// typeIdentity returns the address of t's type descriptor. It decides only
// between keys of two distinct types that nothing else tells apart: same name,
// same shape and equal contents.
func typeIdentity(t reflect.Type) uintptr {
	if rv := reflect.ValueOf(t); rv.Kind() == reflect.Pointer {
		return rv.Pointer()
	}
	return 0
}

// dynamicMapKey returns the value an interface-typed key holds, or the invalid
// Value for a nil interface; any other key is returned as it is.
func dynamicMapKey(k reflect.Value) reflect.Value {
	for k.Kind() == reflect.Interface {
		if k.IsNil() {
			return reflect.Value{}
		}
		k = k.Elem()
	}
	return k
}

// mapKeyTypeName names the dynamic type of k for ordering; the nil interface
// has a name of its own.
func mapKeyTypeName(k reflect.Value) string {
	if !k.IsValid() {
		return "<nil>"
	}
	return k.Type().PkgPath() + " " + k.Type().String()
}

// compareSameTypeKeys compares two values of the same type, or of two types
// compareTypes cannot tell apart (one kind tree), by their own bits,
// never by what they refer to: numbers numerically, strings and booleans by
// value, pointers, channels, unsafe pointers, maps and functions by the address
// they hold, slices by their data address, length and capacity, interfaces by
// compareKeyContents, and structs and arrays field by field and element by
// element, unexported fields included. Key kinds are a subset of these.
func compareSameTypeKeys(a, b reflect.Value) int {
	switch a.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return cmp.Compare(a.Int(), b.Int())
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return cmp.Compare(a.Uint(), b.Uint())
	case reflect.Float32, reflect.Float64:
		return compareFloats(a.Float(), b.Float())
	case reflect.Complex64, reflect.Complex128:
		if c := compareFloats(real(a.Complex()), real(b.Complex())); c != 0 {
			return c
		}
		return compareFloats(imag(a.Complex()), imag(b.Complex()))
	case reflect.String:
		return strings.Compare(a.String(), b.String())
	case reflect.Bool:
		switch {
		case a.Bool() == b.Bool():
			return 0
		case b.Bool():
			return -1
		}
		return 1
	case reflect.Pointer, reflect.Chan, reflect.UnsafePointer, reflect.Map, reflect.Func:
		return cmp.Compare(a.Pointer(), b.Pointer())
	case reflect.Slice:
		if c := cmp.Compare(a.Pointer(), b.Pointer()); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Len(), b.Len()); c != 0 {
			return c
		}
		return cmp.Compare(a.Cap(), b.Cap())
	case reflect.Interface:
		return compareKeyContents(a, b)
	case reflect.Struct:
		for i := 0; i < a.NumField(); i++ {
			if c := compareSameTypeKeys(a.Field(i), b.Field(i)); c != 0 {
				return c
			}
		}
	case reflect.Array:
		for i := 0; i < a.Len(); i++ {
			if c := compareSameTypeKeys(a.Index(i), b.Index(i)); c != 0 {
				return c
			}
		}
	}
	return 0
}

// compareFloats orders floats numerically, NaNs first, and NaNs among
// themselves by their bits.
func compareFloats(a, b float64) int {
	if c := cmp.Compare(a, b); c != 0 {
		return c
	}
	if math.IsNaN(a) {
		return cmp.Compare(math.Float64bits(a), math.Float64bits(b))
	}
	return 0
}

// outcomeError returns the per-field diagnostic an outcome carries for err. A
// resolver failure keeps its scheme and the category of what went wrong, and
// nothing else: the resolver interface places no limit on what its error says,
// so neither that error, the credential name nor the reference travels into an
// outcome a caller may log or serialize. The category is the wrapped cause:
//
//   - *InvalidSecretURIError, with Raw empty: the reference itself is malformed,
//     a configuration fix;
//   - *SecretNotFoundError, with Name empty: the backend holds no such secret,
//     a configuration or provisioning fix;
//   - context.Canceled or context.DeadlineExceeded: the walk's context ended;
//   - otherwise an unexported sentinel: the backend or the resolver failed, and
//     a retry may succeed.
//
// The scheme is the one the registry recorded for the resolver it called, never
// a field of the resolver's own error.
//
// A *ResolutionFailedError anywhere in err's chain is classified first. The
// registry wraps every resolver failure in one, so a resolver whose own error
// is, or wraps, one of the walker's error types still yields a
// *ResolutionFailedError naming its scheme, and that walker type is only its
// cause, reduced to the withheld category like any other. An error the walker
// raises itself (an *UnresolvableTargetError, *UnwritableTargetError or
// *ResolvedReadError, none of which wraps a resolver failure) keeps its type
// and its read cause, with its path rewritten to outcomePath, the field's
// outcome path, so a map key never reaches an outcome.
func outcomeError(err error, outcomePath string) error {
	var rfe *ResolutionFailedError
	var unresolvable *UnresolvableTargetError
	var unwritable *UnwritableTargetError
	var readErr *ResolvedReadError
	switch {
	case errors.As(err, &rfe):
		return &ResolutionFailedError{Scheme: rfe.Scheme, Err: resolverFailureCategory(rfe.Scheme, rfe.Err)}
	case errors.As(err, &unresolvable):
		return &UnresolvableTargetError{Path: outcomePath}
	case errors.As(err, &unwritable):
		return &UnwritableTargetError{Path: outcomePath}
	case errors.As(err, &readErr):
		return &ResolvedReadError{Path: outcomePath, Err: readErr.Err}
	}
	return err
}

// resolverFailureCategory reduces a resolver's error to a category that is safe
// to log: one of the error types or sentinels outcomeError documents, with
// every field that could hold a name, a reference or a value left empty. scheme
// is the registry's scheme for the resolver; nothing is copied from err itself.
func resolverFailureCategory(scheme string, err error) error {
	var invalid *InvalidSecretURIError
	if errors.As(err, &invalid) {
		return &InvalidSecretURIError{}
	}
	var notFound *SecretNotFoundError
	if errors.As(err, &notFound) {
		return &SecretNotFoundError{Scheme: scheme}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	}
	return errResolverDetailWithheld
}

// ProcessorOption is a functional option for ConfigProcessor.
type ProcessorOption func(*ConfigProcessor)

// WithFailClosed configures the processor to return ErrUnresolvedSecretURI
// as the error from Process when any field in Unresolved is non-empty or
// any resolution error was recorded. The *ProcessResult is still returned
// alongside the error so callers can inspect diagnostics.
func WithFailClosed() ProcessorOption {
	return func(p *ConfigProcessor) {
		p.failClosed = true
	}
}

// WithNoPlaintextStrings configures the processor to refuse to write resolved
// plaintext into a plain string field. Such a field keeps its reference, is
// recorded in both ProcessResult.PlaintextSkipped and ProcessResult.Unresolved,
// and its secret is never fetched from the backend at all.
//
// This is the migration ratchet for a consumer moving off plain string fields:
// turn the option on, read PlaintextSkipped to get the exact list of fields
// that still leak, and convert them to a SecretValue target one at a time until
// the list is empty. Combine it with WithFailClosed once it is, and the
// processor then fails any boot that would have produced a plaintext string.
func WithNoPlaintextStrings() ProcessorOption {
	return func(p *ConfigProcessor) {
		p.noPlaintextStrings = true
	}
}

// ConfigProcessor walks arbitrary configuration structs via reflection and
// resolves fields that carry a known-scheme secret URI. It recognises two
// targets:
//
//   - a SecretValue (or *SecretValue) field, the protected target: the
//     reference is taken from its Raw field and the resolved plaintext is
//     sealed into the value's own go-enclave sealed enclave (secure.Secret),
//     so it never rests in a Go string. Raw is left untouched — it records
//     where the secret came from.
//     A protected target must reference a secret held elsewhere; one holding
//     nothing, an inline "literal://" secret, a bare value or an unclaimed
//     scheme is reported rather than skipped. An optional secret is spelled as
//     a *SecretValue whose pointer is nil.
//   - a settable exported string field, the plain target: the resolved
//     plaintext is written back over the reference, where it lives in the
//     garbage-collected heap for the lifetime of the process.
//
// The plain target is deprecated in favour of the protected one; see
// WithNoPlaintextStrings for the migration path. Every other field kind, and
// any non-settable field, is skipped.
type ConfigProcessor struct {
	registry           *ResolverRegistry
	failClosed         bool
	noPlaintextStrings bool
}

// NewConfigProcessor creates a ConfigProcessor backed by reg.
// Options are applied in order.
func NewConfigProcessor(reg *ResolverRegistry, opts ...ProcessorOption) *ConfigProcessor {
	p := &ConfigProcessor{registry: reg}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Process walks cfgPtr (must be a non-nil pointer to a struct), resolves every
// SecretValue target and every settable exported string field whose value
// IsSecretURI in place, and returns a ProcessResult.
//
// Returns ErrNilContext when ctx is nil.
// Returns ProcessorInputError when cfgPtr is nil, not a pointer, or
// points to a non-struct value.
// Returns ErrUnresolvedSecretURI, alongside the non-nil result, whenever a
// protected SecretValue target failed to resolve — unconditionally — or when
// WithFailClosed is active and Unresolved or Errors is non-empty.
func (p *ConfigProcessor) Process(ctx context.Context, cfgPtr any) (*ProcessResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if cfgPtr == nil {
		return nil, &ProcessorInputError{Msg: "config must not be nil"}
	}
	rv := reflect.ValueOf(cfgPtr)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return nil, &ProcessorInputError{Msg: "config must be a non-nil pointer to a struct"}
	}
	elem := rv.Elem()
	if elem.Kind() != reflect.Struct {
		return nil, &ProcessorInputError{Msg: "config must be a pointer to a struct"}
	}

	result := &ProcessResult{
		Unresolved:          make([]string, 0),
		ProtectedUnresolved: make([]string, 0),
		PlaintextSkipped:    make([]string, 0),
		Errors:              make([]error, 0),
		Outcomes:            make([]ReferenceOutcome, 0),
	}
	p.processValue(ctx, elem, walkPath{}, result, 0)

	// A protected target that did not resolve fails the call whatever the
	// options say. Choosing the type IS the request to fail closed on it, and a
	// caller who reads only the error — the normal Go contract — must not be
	// told a config is ready when a secret it declared protected is missing,
	// stale or unverified.
	if len(result.ProtectedUnresolved) > 0 {
		return result, ErrUnresolvedSecretURI
	}
	if p.failClosed && (len(result.Unresolved) > 0 || len(result.Errors) > 0) {
		return result, ErrUnresolvedSecretURI
	}
	return result, nil
}

// maxWalkDepth bounds how deeply processValue recurses. Config graphs are
// shallow trees, so a generous limit catches reference cycles (which would
// otherwise recurse until the stack overflows) without rejecting any realistic
// configuration.
const maxWalkDepth = 64

// processValue dispatches to the type-appropriate handler. depth is the current
// recursion depth; when it exceeds maxWalkDepth the walk records an error and
// stops descending, guarding against cyclic config graphs.
func (p *ConfigProcessor) processValue(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult, depth int) {
	if depth > maxWalkDepth {
		result.Errors = append(result.Errors, &MaxDepthExceededError{Path: path.full})
		return
	}
	// A SecretValue is a protected leaf, resolved into its own enclave and
	// never descended into. Descending would treat its exported Raw reference
	// as an ordinary string field and overwrite it with the plaintext, which
	// would both destroy the reference and defeat the whole point of the type.
	if v.Type() == secretValueType {
		p.processSecretValue(ctx, v, path, result)
		return
	}
	switch v.Kind() {
	case reflect.Struct:
		p.processStruct(ctx, v, path, result, depth)
	case reflect.Pointer:
		// A nil pointer is skipped, not descended -- there is nothing here to
		// walk. That is also the boundary of what this package guarantees:
		// a required SecretValue nested inside a nil pointer (a whole config
		// section deleted, e.g. `Database *DatabaseConfig`) is never reached,
		// so its requiredness is never checked here. This package walks the
		// VALUE it is handed, not the TYPE against a schema, so it cannot
		// tell "this section is optional and was omitted" from "this section
		// is required and was deleted" -- that is a decision about the shape
		// of the config, not about one field's secret, and it belongs to the
		// consumer's own Validate(), the same place it already checks that
		// other required sections are present (docs/credentials/
		// secret-resolution.md, "The boundary: requiredness only for a leaf
		// the walk reaches").
		if !v.IsNil() {
			p.processValue(ctx, v.Elem(), path.byReference(), result, depth+1)
		}
	case reflect.Slice:
		p.processSlice(ctx, v, path, result, depth)
	case reflect.Map:
		p.processMap(ctx, v, path, result, depth)
	case reflect.String:
		p.processString(ctx, v, path, result)
	case reflect.Interface:
		if !v.IsNil() {
			// The path passes unchanged: a non-pointer dynamic value is a
			// copy that sits in the storage holding the interface, so inside
			// an unwritable map entry it stays unwritable. A pointer dynamic
			// value leaves that storage in the Pointer case above.
			p.processInterface(ctx, v, path, result, depth)
		}
	}
}

// processInterface descends through a non-nil interface value. A SecretValue
// stored in an interface by value is not addressable, so it cannot be resolved
// where it sits: it is resolved through an addressable copy that is assigned
// back when the interface itself is settable, and recorded as unresolved when
// it is not. Every other dynamic type is walked exactly as before.
func (p *ConfigProcessor) processInterface(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult, depth int) {
	elem := v.Elem()
	if elem.Type() != secretValueType {
		p.processValue(ctx, elem, path, result, depth+1)
		return
	}
	if !v.CanSet() {
		p.recordUnwritableTarget(elem, path, result)
		return
	}
	target := reflect.New(elem.Type()).Elem()
	target.Set(elem)
	p.processValue(ctx, target, path, result, depth+1)
	v.Set(target)
}

// resolvableTarget reports whether raw is something a protected target can
// actually resolve, recording an UnresolvableTargetError when it is not.
//
// A protected target must REFERENCE a secret held elsewhere. An inline
// "literal://" secret and a bare value both carry the secret in Raw itself —
// an ordinary Go string that outlives the walk and can never be wiped, which
// is precisely what the target exists to prevent — and an empty value or an
// unclaimed scheme means no secret arrives at all. None of those can be
// honoured, so none of them is passed over in silence.
func (p *ConfigProcessor) resolvableTarget(raw string, path walkPath, result *ProcessResult) bool {
	if p.holdsReference(raw) {
		return true
	}
	// What the target holds instead fails closed like any other unresolved
	// target, but it is not a reference — nothing, an inline value or a word
	// no resolver claims — so the per-reference outcome report has nothing to
	// list. An outcome for it would add a field that held only an inline value
	// to the reference inventory.
	recordProtectedAggregates(path, &UnresolvableTargetError{Path: path.full}, result)
	return false
}

// holdsReference reports whether raw, the Raw of a protected target, is a
// secret reference: a scheme a registered resolver claims. An empty value, an
// inline "literal://" secret and a bare or unclaimed value are not.
func (p *ConfigProcessor) holdsReference(raw string) bool {
	return raw != "" && !strings.HasPrefix(raw, literalPrefix) && p.registry.IsSecretURI(raw)
}

// recordUnwritableTarget reports a protected target the walk can reach but
// cannot write to, so a fail-closed boot sees it instead of silently accepting
// a config whose secret was never resolved.
//
// The target's existing enclave is destroyed first, as processSecretValue
// does before it refills a target: the copy shares the enclave with the value
// the walk cannot replace, so destroying it through the copy leaves nothing a
// previous walk resolved usable there. A refresh that cannot write a target
// fails, and a failed refresh never leaves the previous secret usable.
func (p *ConfigProcessor) recordUnwritableTarget(v reflect.Value, path walkPath, result *ProcessResult) {
	if !v.CanInterface() {
		return
	}
	sv, ok := v.Interface().(SecretValue)
	if !ok {
		return
	}
	sv.Clear()
	err := &UnwritableTargetError{Path: path.full}
	if !p.holdsReference(sv.Raw) {
		recordProtectedAggregates(path, err, result)
		return
	}
	p.recordProtectedFailure(path, err, result)
}

// processStruct iterates over exported struct fields and recurses into each.
func (p *ConfigProcessor) processStruct(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult, depth int) {
	t := v.Type()
	for i := 0; i < v.NumField(); i++ {
		field := v.Field(i)
		ft := t.Field(i)
		if !ft.IsExported() {
			continue
		}
		p.processValue(ctx, field, path.field(ft.Name), result, depth+1)
	}
}

// processSlice iterates over slice elements.
func (p *ConfigProcessor) processSlice(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult, depth int) {
	for i := 0; i < v.Len(); i++ {
		p.processValue(ctx, v.Index(i), path.index(i), result, depth+1)
	}
}

// processMap iterates map key-value pairs in sortedMapEntries order, each value
// taken with its key, never looked up again by it. String map values are
// resolved and written back via SetMapIndex because map values are not
// addressable. Struct map values — including a SecretValue target — are
// processed via an addressable copy that is then stored back. Other value
// kinds are recursed into directly.
//
// An entry whose key does not equal itself (a NaN, or a key holding one) can
// be neither looked up nor written back: SetMapIndex would add a new entry
// beside it. Its value is walked as an unwritable one: a reference in a
// string value is not fetched and fails as an *UnwritableTargetError, and
// anything else is walked in place, where the walk reports what it cannot
// write.
func (p *ConfigProcessor) processMap(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult, depth int) {
	for ord, e := range sortedMapEntries(v) {
		key, val := e.key, e.val
		keyPath := path.entry(key, ord)
		writable := mapKeyIsReflexive(key)
		if writable {
			// The sorted list fixes only the order. The value is read again
			// here, just before it is processed: a walk of an earlier entry can
			// reach this same map (a cycle, or a second path to it) and store a
			// resolved SecretValue under this key. Processing the copy taken
			// before that walk would resolve a fresh enclave from the stale
			// value and overwrite the stored one without destroying its
			// enclave. A key that is not reflexive cannot be looked up, but its
			// entry is never written either, so its listed value stays current.
			cur := v.MapIndex(key)
			if !cur.IsValid() {
				continue
			}
			val = cur
		}

		switch val.Kind() {
		case reflect.String:
			raw := val.String()
			if raw == "" || !p.registry.IsSecretURI(raw) {
				continue
			}
			if p.noPlaintextStrings {
				result.PlaintextSkipped = append(result.PlaintextSkipped, keyPath.full)
				result.Unresolved = append(result.Unresolved, keyPath.full)
				result.addOutcome(keyPath, ReferenceSkipped, nil)
				continue
			}
			if !writable {
				err := &UnwritableTargetError{Path: keyPath.full}
				result.Errors = append(result.Errors, err)
				result.Unresolved = append(result.Unresolved, keyPath.full)
				result.addOutcome(keyPath, ReferenceFailed, err)
				continue
			}
			sv, err := p.registry.Resolve(ctx, raw)
			if err != nil {
				result.Errors = append(result.Errors, err)
				result.Unresolved = append(result.Unresolved, keyPath.full)
				result.addOutcome(keyPath, ReferenceFailed, err)
				continue
			}
			plain, ok := p.readResolved(ctx, sv, keyPath, result)
			if !ok {
				continue
			}
			// Build a value of the map's element type so a named string type
			// (e.g. map[string]Password) is assignable; a bare string is not
			// assignable to a defined string type and would panic SetMapIndex.
			nv := reflect.New(val.Type()).Elem()
			nv.SetString(plain)
			v.SetMapIndex(key, nv)
			result.Resolved++
			result.addOutcome(keyPath, ReferenceResolved, nil)
		case reflect.Struct:
			if !writable {
				// Walked as it is: its fields cannot be set, so the walk
				// reports what it cannot write instead of resolving into a
				// copy that could never be stored back. The path carries the
				// condition, so a string field holding a reference fails as
				// unwritable, exactly as a string value under this key does.
				keyPath.unwritable = true
				p.processValue(ctx, val, keyPath, result, depth+1)
				continue
			}
			// Map struct values are not addressable; work on an addressable copy
			// and store it back once processing completes.
			newVal := reflect.New(val.Type())
			newVal.Elem().Set(val)
			p.processValue(ctx, newVal.Elem(), keyPath, result, depth+1)
			v.SetMapIndex(key, newVal.Elem())
		case reflect.Interface:
			// A SecretValue boxed in an interface map value is doubly
			// unaddressable, so it gets the same addressable-copy treatment and
			// is stored back under its key. Any other dynamic type is walked as
			// before. Under a key that cannot be written back, the boxed
			// SecretValue is reported as unwritable, and any other dynamic value
			// is walked with the path marked unwritable: a non-pointer dynamic
			// value stays in the entry's own storage, so a reference in a string
			// or a struct's field fails exactly as under a struct value.
			if val.IsNil() {
				continue
			}
			if dyn := val.Elem(); dyn.Type() == secretValueType {
				if !writable {
					p.recordUnwritableTarget(dyn, keyPath, result)
					continue
				}
				newVal := reflect.New(dyn.Type()).Elem()
				newVal.Set(dyn)
				p.processValue(ctx, newVal, keyPath, result, depth+1)
				v.SetMapIndex(key, newVal)
				continue
			}
			keyPath.unwritable = !writable
			p.processValue(ctx, val, keyPath, result, depth+1)
		default:
			// The path stays writable: a pointer's target, a slice's elements
			// and a map's entries are reached by reference, not held in this
			// entry's storage, and each decides for itself (see walkPath).
			p.processValue(ctx, val, keyPath, result, depth+1)
		}
	}
}

// secretValueType is the reflect type of the protected resolution target. It
// is compared by identity rather than by assignability: a type that merely
// embeds a SecretValue is an ordinary struct to the walker, and its embedded
// field is reached — and protected — by the normal recursion.
var secretValueType = reflect.TypeOf(SecretValue{})

// processSecretValue resolves a protected target in place: the reference is
// read from the value's Raw field and the resolved plaintext is sealed into the
// value's own enclave, so it never passes through a Go string. Raw is left as
// it was — it records where the secret came from.
//
// Every non-nil target the walk reaches must end in one of two outcomes:
// resolved, or reported. A target it cannot address — and so cannot write the
// enclave into — is recorded rather than skipped, and so is one that holds
// nothing resolvable. Silence is reserved for the nil pointer, which is how an
// optional secret is spelled.
func (p *ConfigProcessor) processSecretValue(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult) {
	if !v.CanAddr() || !v.CanInterface() {
		p.recordUnwritableTarget(v, path, result)
		return
	}
	target, ok := v.Addr().Interface().(*SecretValue)
	if !ok {
		return
	}
	// Destroy whatever the target already held before trying to fill it again.
	// A second Process over an already-resolved config — a refresh after a
	// rotation, a re-read after a reload — must not leave the previous secret
	// usable when the new one cannot be fetched: a revoked credential would go
	// on authenticating for as long as its backend stayed down.
	target.Clear()
	if !p.resolvableTarget(target.Raw, path, result) {
		return
	}
	resolved, err := p.registry.Resolve(ctx, target.Raw)
	if err != nil {
		p.recordProtectedFailure(path, err, result)
		return
	}
	target.adopt(resolved)
	result.Resolved++
	result.addOutcome(path, ReferenceResolved, nil)
}

// recordProtectedFailure reports a protected target that was reached and not
// resolved. Every such target lands in Unresolved and in ProtectedUnresolved,
// which is what makes Process return an error whether or not the caller asked
// for WithFailClosed.
func (p *ConfigProcessor) recordProtectedFailure(path walkPath, err error, result *ProcessResult) {
	recordProtectedAggregates(path, err, result)
	result.addOutcome(path, ReferenceFailed, err)
}

// recordProtectedAggregates records a protected target that was not resolved
// in Errors, Unresolved and ProtectedUnresolved without adding an outcome. It
// is used on its own for a target that held no reference at all: the target
// still fails closed, but an outcome reports a reference and there is none.
func recordProtectedAggregates(path walkPath, err error, result *ProcessResult) {
	result.Errors = append(result.Errors, err)
	result.Unresolved = append(result.Unresolved, path.full)
	result.ProtectedUnresolved = append(result.ProtectedUnresolved, path.full)
}

// processString resolves a settable string field in place when it contains a
// known-scheme secret URI. A non-settable string holding one is left alone and
// reported as a ReferenceSkipped outcome only, unless it sits inside the value
// of a map entry that cannot be written back: that one is reported by
// recordUnwritableString and fails closed. Under
// WithNoPlaintextStrings the field is recorded and left untouched instead.
func (p *ConfigProcessor) processString(ctx context.Context, v reflect.Value, path walkPath, result *ProcessResult) {
	raw := v.String()
	if raw == "" || !p.registry.IsSecretURI(raw) {
		return
	}
	if !v.CanSet() && path.unwritable {
		p.recordUnwritableString(path, result)
		return
	}
	if !v.CanSet() {
		// A reference in a string the walk cannot write — the dynamic value
		// of an interface, such as an `any` field or a map[string]any value —
		// stays where it is and is not fetched, as before, but it is reported
		// as skipped rather than passed over in silence. The aggregates keep
		// their meaning and do not change.
		result.addOutcome(path, ReferenceSkipped, nil)
		return
	}
	if p.noPlaintextStrings {
		result.PlaintextSkipped = append(result.PlaintextSkipped, path.full)
		result.Unresolved = append(result.Unresolved, path.full)
		result.addOutcome(path, ReferenceSkipped, nil)
		return
	}
	sv, err := p.registry.Resolve(ctx, raw)
	if err != nil {
		result.Errors = append(result.Errors, err)
		result.Unresolved = append(result.Unresolved, path.full)
		result.addOutcome(path, ReferenceFailed, err)
		return
	}
	plain, ok := p.readResolved(ctx, sv, path, result)
	if !ok {
		return
	}
	v.SetString(plain)
	result.Resolved++
	result.addOutcome(path, ReferenceResolved, nil)
}

// recordUnwritableString reports a string holding a reference inside the value
// of a map entry that cannot be written back, as processMap reports a string
// value under such a key: under WithNoPlaintextStrings it is skipped and
// recorded in PlaintextSkipped, and otherwise it is not fetched and fails as an
// *UnwritableTargetError. Either way it lands in Unresolved, so WithFailClosed
// refuses the config.
func (p *ConfigProcessor) recordUnwritableString(path walkPath, result *ProcessResult) {
	result.Unresolved = append(result.Unresolved, path.full)
	if p.noPlaintextStrings {
		result.PlaintextSkipped = append(result.PlaintextSkipped, path.full)
		result.addOutcome(path, ReferenceSkipped, nil)
		return
	}
	err := &UnwritableTargetError{Path: path.full}
	result.Errors = append(result.Errors, err)
	result.addOutcome(path, ReferenceFailed, err)
}

// readResolved reads a resolved plain-string value out of its sealed form and
// destroys the SecretValue either way. A value that exists but cannot be read
// fails CLOSED: it is recorded as a *ResolvedReadError and the path as
// Unresolved, and ok is false so the caller leaves the field holding its
// reference. Writing "" there instead would erase the reference and count an
// empty credential as resolved, indistinguishable from a secret that is
// legitimately empty.
func (p *ConfigProcessor) readResolved(ctx context.Context, sv *SecretValue, path walkPath, result *ProcessResult) (string, bool) {
	defer sv.Clear()
	plain, err := sv.readString(ctx)
	if err != nil {
		readErr := &ResolvedReadError{Path: path.full, Err: err}
		result.Errors = append(result.Errors, readErr)
		result.Unresolved = append(result.Unresolved, path.full)
		result.addOutcome(path, ReferenceFailed, readErr)
		return "", false
	}
	return plain, true
}
