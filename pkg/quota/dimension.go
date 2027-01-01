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

package quota

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
)

// DimensionKind says what a value of a dimension is.
type DimensionKind string

const (
	// DimensionQuota is a number: how much of something a tenant may have.
	DimensionQuota DimensionKind = "quota"
	// DimensionSwitch is granted or not.
	DimensionSwitch DimensionKind = "switch"
	// DimensionSet is the set of the names granted.
	DimensionSet DimensionKind = "set"
	// DimensionUsage is recorded and never limited.
	DimensionUsage DimensionKind = "usage"
)

// unlimited is the value of a quota without a limit.
const unlimited int64 = -1

// EntitlementValue is the value of an entitlement: Granted of a
// DimensionSwitch, Names of a DimensionSet.
type EntitlementValue struct {
	Granted bool     `json:"granted,omitempty" yaml:"granted,omitempty"`
	Names   []string `json:"names,omitempty" yaml:"names,omitempty"`
}

// isZero reports whether the value grants nothing.
func (v EntitlementValue) isZero() bool {
	return !v.Granted && len(v.Names) == 0
}

// Dimension is one thing a tenant's plan can limit or grant.
type Dimension struct {
	// Name is the dimension's name in the whole deployment. One that a layer
	// above go-qrdb declares is its owner's name, one dot and a name without
	// a dot: "quicbaas.units".
	Name string
	// Unit is text for a person ("databases", "bytes"). Nothing computes
	// with it, and a DimensionQuota has one.
	Unit string
	Kind DimensionKind
	// Default is what a DimensionQuota allows where nobody set a value: 0 is
	// none and -1 is unlimited.
	Default int64
	// DefaultEntitlement is what a DimensionSwitch or a DimensionSet grants
	// where nobody set a value.
	DefaultEntitlement EntitlementValue
	// PerItem marks a quota that one request is compared with and that has
	// no use of its own.
	PerItem bool
	// Count is the tenant's present use of a DimensionQuota, counted from the
	// owner's records. It is nil where the use is stored on the tenant's
	// record, and for a PerItem quota. No other kind has one.
	Count CountFunc
}

// check returns why owner cannot declare d, or nil. The empty owner is
// go-qrdb itself, whose names have no prefix.
func (d *Dimension) check(owner string) error {
	refuse := func(reason string) error {
		return &DimensionNameError{Owner: owner, Name: d.Name, Reason: reason}
	}
	prefix, _, prefixed := splitDimensionName(d.Name)
	switch {
	case owner == "" && (d.Name == "" || strings.Contains(d.Name, ".")):
		return refuse("a name of go-qrdb's own has no dot")
	case owner != "" && (!prefixed || prefix != owner):
		return refuse("the name is not the owner's name, one dot and a name")
	}
	switch d.Kind {
	case DimensionQuota:
		if strings.TrimSpace(d.Unit) == "" {
			return refuse("a quota has a unit")
		}
		if d.Default < unlimited {
			return refuse("the default is below -1")
		}
		if !d.DefaultEntitlement.isZero() {
			return refuse("a quota grants no entitlement")
		}
		if d.PerItem && d.Count != nil {
			return refuse("a per-item quota has no use to count")
		}
		return nil
	case DimensionUsage:
		if d.Default != 0 || !d.DefaultEntitlement.isZero() || d.PerItem || d.Count != nil {
			return &UnlimitedDimensionError{Name: d.Name}
		}
		return nil
	case DimensionSwitch, DimensionSet:
		if d.Default != 0 || d.PerItem || d.Count != nil {
			return refuse("an entitlement has no number")
		}
		if d.Kind == DimensionSwitch && len(d.DefaultEntitlement.Names) > 0 {
			return refuse("a switch grants no names")
		}
		if d.Kind == DimensionSet && d.DefaultEntitlement.Granted {
			return refuse("a set grants names only")
		}
		return nil
	default:
		return refuse("the kind is unknown")
	}
}

// splitDimensionName splits a layer's name into its owner and the rest. ok is
// false for a name that is not of that form.
func splitDimensionName(name string) (owner, rest string, ok bool) {
	owner, rest, found := strings.Cut(name, ".")
	return owner, rest, found && owner != "" && rest != "" && !strings.Contains(rest, ".")
}

// dimensionCount is one owner's count of a dimension.
type dimensionCount struct {
	owner string
	count CountFunc
}

// registeredDimension is a dimension with its owner and every count of it.
type registeredDimension struct {
	Dimension
	owner  string
	counts []dimensionCount
}

// Registry holds the dimensions of a deployment: go-qrdb's own, and those the
// layers above it declare before the node starts. It is safe for concurrent
// use. NewRegistry makes one, and the zero value is NewRegistry(false).
type Registry struct {
	keepUnknown bool

	// builtins declares go-qrdb's own dimensions once, before the first use.
	builtins sync.Once

	mu         sync.RWMutex
	dimensions map[string]*registeredDimension
	closed     bool
	// refused is every refusal before the close, which Close returns.
	refused error
}

// NewRegistry returns a registry that holds go-qrdb's own dimensions.
//
// keepUnknown is for a server that programs dial: the layers above it are not
// in its process, so a value for a name with an owner's prefix that nobody
// registered is kept. A program that composes a node has every layer in it and
// passes false: there such a name is refused.
func NewRegistry(keepUnknown bool) *Registry {
	r := &Registry{keepUnknown: keepUnknown}
	r.declareBuiltins()
	return r
}

// declareBuiltins declares go-qrdb's own dimensions where that is not done yet.
// Every method calls it before it takes r.mu.
func (r *Registry) declareBuiltins() {
	r.builtins.Do(func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.dimensions = make(map[string]*registeredDimension)
		r.refused = r.declare("", builtinDimensions())
	})
}

// Register declares the dimensions of owner, a layer above go-qrdb: all of
// them, or none when one is refused. It returns *RegistryClosedError after the
// close, *DuplicateDimensionError for a name that is declared already,
// *DimensionNameError for a declaration that is not valid, and
// *UnlimitedDimensionError for a DimensionUsage with a limit or a count. A
// refusal before the close also stops the node's start: Close returns it.
func (r *Registry) Register(owner string, dimensions ...Dimension) error {
	r.declareBuiltins()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return &RegistryClosedError{Owner: owner}
	}
	var err error
	if owner == "" {
		err = &DimensionNameError{Reason: "a layer declares its dimensions under its own name"}
	} else {
		err = r.declare(owner, dimensions)
	}
	r.refused = errors.Join(r.refused, err)
	return err
}

// declare adds the dimensions of owner, or none of them. The caller holds
// r.mu or has the only reference to r.
func (r *Registry) declare(owner string, dimensions []Dimension) error {
	declared := make(map[string]*registeredDimension, len(dimensions))
	for i := range dimensions {
		d := dimensions[i]
		if err := d.check(owner); err != nil {
			return err
		}
		first, taken := r.dimensions[d.Name]
		if !taken {
			first, taken = declared[d.Name]
		}
		if taken {
			return &DuplicateDimensionError{Name: d.Name, Owner: first.owner}
		}
		entry := &registeredDimension{Dimension: cloneDimension(d), owner: owner}
		if d.Count != nil {
			entry.counts = []dimensionCount{{owner: owner, count: d.Count}}
		}
		declared[d.Name] = entry
	}
	maps.Copy(r.dimensions, declared)
	return nil
}

// AddCount adds the count of owner to the registered quota name: the use of
// the quota is the sum of its counts, and each owner counts only what it
// created. The count of the dimension's own owner is its Count, as if Register
// had declared it. It returns *RegistryClosedError after the close,
// *UnknownDimensionError for a name nobody registered,
// *UnlimitedDimensionError for a DimensionUsage, *DuplicateDimensionError for
// a second count of one owner, and *DimensionNameError for a dimension that
// has no use to count or a missing owner or count. A refusal before the close
// also stops the node's start: Close returns it.
func (r *Registry) AddCount(owner, name string, count CountFunc) error {
	r.declareBuiltins()
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return &RegistryClosedError{Owner: owner}
	}
	err := r.addCount(owner, name, count)
	r.refused = errors.Join(r.refused, err)
	return err
}

// addCount is AddCount for a caller that holds r.mu.
func (r *Registry) addCount(owner, name string, count CountFunc) error {
	entry, ok := r.dimensions[name]
	switch {
	case !ok:
		return &UnknownDimensionError{Name: name}
	case entry.Kind == DimensionUsage:
		return &UnlimitedDimensionError{Name: name}
	case owner == "":
		return &DimensionNameError{Name: name, Reason: "a count is added under its owner's name"}
	case count == nil:
		return &DimensionNameError{Owner: owner, Name: name, Reason: "the count is missing"}
	case entry.Kind != DimensionQuota || entry.PerItem:
		return &DimensionNameError{Owner: owner, Name: name, Reason: "the dimension has no use to count"}
	}
	for _, c := range entry.counts {
		if c.owner == owner {
			return &DuplicateDimensionError{Name: name, Owner: owner, Count: true}
		}
	}
	entry.counts = append(entry.counts, dimensionCount{owner: owner, count: count})
	if owner == entry.owner {
		entry.Count = count
	}
	return nil
}

// Close ends the declarations: the node starts. It returns every refusal of a
// declaration before it, and a node whose registry returns one does not start.
// A second Close returns the same.
func (r *Registry) Close() error {
	r.declareBuiltins()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closed = true
	return r.refused
}

// Lookup returns the dimension registered under name.
func (r *Registry) Lookup(name string) (Dimension, bool) {
	r.declareBuiltins()
	r.mu.RLock()
	defer r.mu.RUnlock()
	entry, ok := r.dimensions[name]
	if !ok {
		return Dimension{}, false
	}
	return cloneDimension(entry.Dimension), true
}

// Limitable returns the dimension a value is given for, in a plan or in a
// tenant's limits. registered is false for a name of a layer above that nobody
// registered and that this registry keeps: its value is stored and returned,
// and nothing here enforces it. Every other name nobody registered is refused
// with *UnknownDimensionError, and a DimensionUsage, which takes no value,
// with *UnlimitedDimensionError.
func (r *Registry) Limitable(name string) (d Dimension, registered bool, err error) {
	d, registered = r.Lookup(name)
	if registered {
		if d.Kind == DimensionUsage {
			return Dimension{}, true, &UnlimitedDimensionError{Name: name}
		}
		return d, true, nil
	}
	if _, _, prefixed := splitDimensionName(name); r.keepUnknown && prefixed {
		return Dimension{}, false, nil
	}
	return Dimension{}, false, &UnknownDimensionError{Name: name}
}

// Use returns the tenant's present use of the registered quota name: the sum
// of its counts, with recorded, the use stored on the tenant's record, where
// the quota's owner has no count of its own. A PerItem quota has no use, and
// Use returns 0 for it. A count that fails, or that answers a negative number,
// refuses the whole with *CountUnavailableError.
func (r *Registry) Use(ctx context.Context, tenantID, name string, recorded int64) (int64, error) {
	r.declareBuiltins()
	r.mu.RLock()
	entry, ok := r.dimensions[name]
	if !ok {
		r.mu.RUnlock()
		return 0, &UnknownDimensionError{Name: name}
	}
	kind, perItem, owner := entry.Kind, entry.PerItem, entry.owner
	counts := slices.Clone(entry.counts)
	r.mu.RUnlock()

	switch {
	case kind == DimensionUsage:
		return 0, &UnlimitedDimensionError{Name: name}
	case kind != DimensionQuota:
		return 0, &DimensionNameError{Owner: owner, Name: name, Reason: "the dimension has no use to count"}
	case perItem:
		return 0, nil
	}
	use := max(recorded, 0)
	if slices.ContainsFunc(counts, func(c dimensionCount) bool { return c.owner == owner }) {
		use = 0
	}
	for _, c := range counts {
		n, err := c.count(ctx, tenantID)
		if err == nil && n < 0 {
			err = errNegativeCount
		}
		if err != nil {
			return 0, &CountUnavailableError{TenantID: tenantID, Name: name, Owner: c.owner, Err: err}
		}
		if n > math.MaxInt64-use {
			use = math.MaxInt64
			continue
		}
		use += n
	}
	return use, nil
}

// cloneDimension returns d with a list of names of its own.
func cloneDimension(d Dimension) Dimension {
	d.DefaultEntitlement.Names = slices.Clone(d.DefaultEntitlement.Names)
	return d
}
