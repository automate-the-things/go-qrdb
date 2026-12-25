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

package dao

import (
	"context"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// SortDirection specifies the direction for query result ordering.
// Values are compatible with the existing SortAscending/SortDescending
// constants in types.go.
type SortDirection = int

// QueryBuilder provides a GORM-style fluent query API for building
// type-safe queries with automatic index selection. Filters are parsed
// and validated at Where() call time, not at Execute() time.
type QueryBuilder[E Entity] struct {
	dao          *genericDAO[E]
	ctx          context.Context
	filters      []filter
	sortField    string
	sortDir      SortDirection
	limit        int
	page         int
	pageSize     int
	groupByField string // field name for aggregation grouping
	err          error  // captures first error from Where() parsing
}

// Find starts a query chain on the DAO. The returned QueryBuilder
// allows chaining Where, OrderBy, Limit, Page, and terminal methods
// (Execute, ExecutePage, First, Count).
func (d *genericDAO[E]) Find(ctx context.Context) *QueryBuilder[E] {
	return &QueryBuilder[E]{
		dao: d,
		ctx: ctx,
	}
}

// Where adds a parameterized filter to the query. A field is named by its
// Go name or its JSON name, validated against the entity struct; a name that
// is both is the Go one. Operators are validated
// against the supported whitelist. Values are always parameterized
// and never string-interpolated.
//
// Supported expressions:
//
//	"field = ?"         — equality
//	"field != ?"        — inequality
//	"field > ?"         — greater than
//	"field >= ?"        — greater than or equal
//	"field < ?"         — less than
//	"field <= ?"        — less than or equal
//	"field IN ?"        — in list (arg must be a slice)
//	"field BETWEEN ? AND ?" — between (requires 2 args)
//	"field PREFIX ?"    — prefix match
func (q *QueryBuilder[E]) Where(expr string, args ...interface{}) *QueryBuilder[E] {
	if q.err != nil {
		return q
	}

	validFields := q.dao.validFieldMap()
	fieldName, op, argCount, err := parseExpression(expr, validFields)
	if err != nil {
		q.err = err
		return q
	}

	// The planner and the evaluator know Go field names only.
	fieldName = q.dao.goFieldName(fieldName)

	// Handle BETWEEN ... AND ... syntax: strip "AND ?" from argCount
	// (already handled by parseExpression returning argCount=2).
	f, buildErr := buildFilter(fieldName, op, argCount, args)
	if buildErr != nil {
		q.err = buildErr
		return q
	}

	q.filters = append(q.filters, *f)
	return q
}

// OrderBy sets the sort field and optional direction for query results.
// Default direction is ascending.
func (q *QueryBuilder[E]) OrderBy(field string, directions ...SortDirection) *QueryBuilder[E] {
	q.sortField = field
	if len(directions) > 0 {
		q.sortDir = directions[0]
	}
	return q
}

// Limit sets the maximum number of results to return.
func (q *QueryBuilder[E]) Limit(n int) *QueryBuilder[E] {
	q.limit = n
	return q
}

// Page sets pagination parameters (1-based page number and page size).
func (q *QueryBuilder[E]) Page(page, pageSize int) *QueryBuilder[E] {
	q.page = page
	q.pageSize = pageSize
	return q
}

// Execute runs the query and returns all matching entities.
func (q *QueryBuilder[E]) Execute() ([]E, error) {
	if q.err != nil {
		return nil, q.err
	}

	entities, err := q.executeQuery()
	if err != nil {
		return nil, err
	}

	// Apply sorting.
	if q.sortField != "" && len(entities) > 1 {
		order := SortAscending
		if q.sortDir == SortDescending {
			order = SortDescending
		}
		sortEntitiesByField(entities, q.sortField, order)
	}

	// Apply limit.
	if q.limit > 0 && len(entities) > q.limit {
		q.dao.discard(entities[q.limit:]...)
		entities = entities[:q.limit]
	}

	return entities, nil
}

// ExecutePage runs a paginated query and returns a PageResult.
func (q *QueryBuilder[E]) ExecutePage() (PageResult[E], error) {
	result := PageResult[E]{
		Entities: make([]E, 0),
	}
	if q.err != nil {
		return result, q.err
	}

	page := q.page
	if page < 1 {
		page = 1
	}
	pageSize := q.pageSize
	if pageSize < 1 {
		pageSize = 25
	}

	entities, err := q.executeQuery()
	if err != nil {
		return result, err
	}

	// Apply sorting.
	if q.sortField != "" && len(entities) > 1 {
		order := SortAscending
		if q.sortDir == SortDescending {
			order = SortDescending
		}
		sortEntitiesByField(entities, q.sortField, order)
	}

	result.Total = len(entities)
	result.Page = page
	result.PageSize = pageSize

	offset := (page - 1) * pageSize
	if offset >= len(entities) {
		q.dao.discard(entities...)
		return result, nil
	}

	end := offset + pageSize
	if end > len(entities) {
		end = len(entities)
	}
	q.dao.discard(entities[:offset]...)
	q.dao.discard(entities[end:]...)
	result.HasMore = end < len(entities)
	result.Entities = entities[offset:end]

	return result, nil
}

// First returns the first matching entity or a NotFoundError if no
// entities match.
func (q *QueryBuilder[E]) First() (E, error) {
	var zero E
	if q.err != nil {
		return zero, q.err
	}

	q.limit = 1
	entities, err := q.Execute()
	if err != nil {
		return zero, err
	}
	if len(entities) == 0 {
		return zero, NotFoundError{EntityType: q.dao.entityType, ID: 0}
	}
	return entities[0], nil
}

// Count returns the count of matching entities.
func (q *QueryBuilder[E]) Count() (int, error) {
	if q.err != nil {
		return 0, q.err
	}

	entities, err := q.executeQuery()
	if err != nil {
		return 0, err
	}
	q.dao.discard(entities...)
	return len(entities), nil
}

// executeQuery is the internal execution method that uses the planner
// to select the optimal execution strategy.
func (q *QueryBuilder[E]) executeQuery() ([]E, error) {
	if len(q.filters) == 0 {
		return q.fullScan()
	}

	// Build planner predicates from parsed filters.
	predicates := make([]planner.Predicate, len(q.filters))
	for i, f := range q.filters {
		predicates[i] = filterToPredicate(f)
	}

	// Build index catalog from registered indexes.
	catalog := q.dao.buildCatalog()
	p := planner.New(catalog)
	plan := p.Plan(predicates)

	entities, err := q.executePlan(plan)
	if err == nil {
		return entities, nil
	}

	// A store may only discover it cannot serve THIS query when it sees it —
	// the SDK transport adapter, for instance, accepts index registration but
	// cannot express an open range bound over a string-typed wire call. The
	// capability probe at construction cannot predict that.
	//
	// A planned query names no access path in its signature, so it is free to
	// choose another one, and the full scan is always available. Falling back
	// keeps the result CORRECT, which is the whole objective; propagating the
	// refusal would fail an ordinary valid query that a slower path answers
	// fine.
	//
	// This is deliberately confined to the planner. A direct QueryByIndex or
	// ScanByIndex call names its access path, so it cannot silently
	// substitute one and still fails closed with the typed error.
	if errors.Is(err, kvstore.ErrIndexUnsupported) {
		return q.fullScanWithFilters()
	}
	return nil, err
}

// executePlan dispatches one plan to its execution strategy.
func (q *QueryBuilder[E]) executePlan(plan *planner.Plan) ([]E, error) {
	switch plan.Type {
	case planner.PlanIndexLookup:
		return q.executeIndexLookup(plan)
	case planner.PlanIndexScan:
		return q.executeIndexScan(plan)
	case planner.PlanCompoundIndexLookup:
		return q.executeCompoundIndexLookup(plan)
	case planner.PlanCompoundIndexScan:
		return q.executeCompoundIndexScan(plan)
	case planner.PlanIndexIntersection:
		return q.executeIndexIntersection(plan)
	default:
		return q.executeFullScan(plan)
	}
}

// fullScanWithFilters scans every entity and applies all of the query's
// filters, which is the access path a refused index plan falls back to. It
// re-evaluates EVERY predicate rather than the plan's post-filters, because
// the plan expected the index to have applied the leading one.
func (q *QueryBuilder[E]) fullScanWithFilters() ([]E, error) {
	entities, err := q.fullScan()
	if err != nil {
		return nil, err
	}
	predicates := make([]planner.Predicate, len(q.filters))
	for i, f := range q.filters {
		predicates[i] = filterToPredicate(f)
	}
	return q.applyPostFilters(entities, predicates), nil
}

// executeIndexLookup executes an exact-value index lookup, one per value of
// an IN predicate, and applies
// post-filters to the results.
func (q *QueryBuilder[E]) executeIndexLookup(plan *planner.Plan) ([]E, error) {
	entities, err := q.dao.queryByIndexValues(q.ctx, plan.IndexField, lookupValues(plan))
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// lookupValues returns the values an index lookup plan asks its index for:
// the set of an IN predicate, or the one value of an equality.
func lookupValues(plan *planner.Plan) []interface{} {
	if plan.ExactValues != nil {
		return plan.ExactValues
	}
	return []interface{}{plan.ExactValue}
}

// executeIndexScan executes a range scan on an index and applies
// post-filters to the results.
func (q *QueryBuilder[E]) executeIndexScan(plan *planner.Plan) ([]E, error) {
	start, end := scanInterval(plan)
	entities, err := q.dao.ScanByIndex(q.ctx, plan.IndexField, start, end)
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// executeCompoundIndexLookup executes an exact-match compound index lookup
// and applies post-filters to the results.
func (q *QueryBuilder[E]) executeCompoundIndexLookup(plan *planner.Plan) ([]E, error) {
	entities, err := q.dao.QueryByCompoundIndex(q.ctx, plan.IndexName, plan.ExactValues)
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// executeCompoundIndexScan executes a compound index prefix + range scan
// and applies post-filters to the results.
func (q *QueryBuilder[E]) executeCompoundIndexScan(plan *planner.Plan) ([]E, error) {
	start, end := scanInterval(plan)
	entities, err := q.dao.ScanByCompoundIndex(q.ctx, plan.IndexName, plan.ExactValues, start, end)
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// scanInterval translates a scan plan's bounds into the half-open interval
// [start, end) a KVStore scan answers. A plan bound is inclusive unless the
// plan flags it exclusive, and the predicate the plan consumed is not
// post-filtered, so the translation must be exact: an exclusive start and an
// inclusive end each become the first term AFTER the value.
//
// That term is named by the value's text with a 0x00 byte appended. For a
// string index it is the byte-order successor of the term itself, and case
// folding leaves it one. For a numeric index the store reads the trailing
// 0x00 as "the term after this number" (kvstore.EntityIndex.Numeric), so it
// is the numeric successor whatever the number's spelling.
func scanInterval(plan *planner.Plan) (start, end interface{}) {
	start, end = plan.RangeStart, plan.RangeEnd
	if plan.RangeStartExclusive && !isNilValue(start) {
		start = successorBound(start)
	}
	if !plan.RangeEndExclusive && !isNilValue(end) {
		end = successorBound(end)
	}
	return start, end
}

// successorBound returns the scan bound naming the first term after v; see
// scanInterval.
func successorBound(v interface{}) string {
	return fmt.Sprint(v) + "\x00"
}

// executeIndexIntersection reads the storage keys each sub-plan's index
// selects and loads the entities whose key is in every one of them. Keys are
// compared, never entities: two decoded copies of one record need not look
// alike, and two records may.
func (q *QueryBuilder[E]) executeIndexIntersection(plan *planner.Plan) ([]E, error) {
	if len(plan.SubPlans) == 0 {
		return q.fullScan()
	}

	var common [][]byte
	for i, sub := range plan.SubPlans {
		keys, err := q.subPlanKeys(sub)
		if err != nil {
			return nil, err
		}
		if i == 0 {
			common = keys
			continue
		}

		selected := make(map[string]struct{}, len(keys))
		for _, k := range keys {
			selected[string(k)] = struct{}{}
		}
		common = slices.DeleteFunc(common, func(k []byte) bool {
			_, ok := selected[string(k)]
			return !ok
		})
	}

	entities, err := q.dao.loadEntities(q.ctx, common)
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// subPlanKeys returns the storage keys one sub-plan of an intersection
// selects. The planner intersects single-field lookups and scans only.
func (q *QueryBuilder[E]) subPlanKeys(sub *planner.Plan) ([][]byte, error) {
	if sub.Type == planner.PlanIndexLookup {
		return q.dao.indexKeys(q.ctx, sub.IndexField, lookupValues(sub))
	}
	start, end := scanInterval(sub)
	return q.dao.scanIndexKeys(q.ctx, sub.IndexField, start, end)
}

// executeFullScan performs a full entity scan and applies all predicates
// as post-filters.
func (q *QueryBuilder[E]) executeFullScan(plan *planner.Plan) ([]E, error) {
	entities, err := q.fullScan()
	if err != nil {
		return nil, err
	}

	if len(plan.PostFilters) > 0 {
		entities = q.applyPostFilters(entities, plan.PostFilters)
	}

	return entities, nil
}

// fullScan retrieves all entities of the DAO's type.
func (q *QueryBuilder[E]) fullScan() ([]E, error) {
	var entities []E

	ctx, cancel := q.dao.ensureTimeout(q.ctx)
	defer cancel()

	err := q.dao.store.Scan(ctx, q.dao.prefixKey(), func(_ string, value []byte) error {
		entity := q.dao.newEntity()
		if err := q.dao.codec.Unmarshal(value, &entity); err != nil {
			return nil // skip malformed entities
		}
		entities = append(entities, entity)
		return nil
	})
	if err != nil {
		q.dao.discard(entities...)
		return nil, err
	}
	return entities, nil
}

// applyPostFilters filters entities in memory using the planner's
// predicate evaluation.
func (q *QueryBuilder[E]) applyPostFilters(entities []E, predicates []planner.Predicate) []E {
	eType := reflect.TypeOf(q.dao.newEntity())
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}

	evaluator, err := planner.NewEntityEvaluator(eType)
	if err != nil {
		return entities // cannot build evaluator, return unfiltered
	}

	var filtered []E
	for _, e := range entities {
		if evaluator.Matches(e, predicates) {
			filtered = append(filtered, e)
			continue
		}
		q.dao.discard(e)
	}
	return filtered
}

// validFieldMap returns a set of valid struct field names for the
// DAO's entity type. Built once per call from reflection. The map
// is used by parseExpression for O(1) field name validation.
func (d *genericDAO[E]) validFieldMap() map[string]struct{} {
	entity := d.newEntity()
	eType := reflect.TypeOf(entity)
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}

	fields := make(map[string]struct{})
	for i := 0; i < eType.NumField(); i++ {
		f := eType.Field(i)
		if !f.IsExported() {
			continue
		}
		fields[f.Name] = struct{}{}
		// Also add JSON field name for convenience.
		jsonTag := f.Tag.Get("json")
		if jsonTag != "" && jsonTag != "-" {
			if idx := strings.IndexByte(jsonTag, ','); idx != -1 {
				jsonTag = jsonTag[:idx]
			}
			if jsonTag != "" {
				fields[jsonTag] = struct{}{}
			}
		}
	}
	return fields
}

// goFieldName returns the Go name of the field that name, a key of
// validFieldMap, refers to. A Go name wins over another field's equal JSON
// name.
func (d *genericDAO[E]) goFieldName(name string) string {
	eType := reflect.TypeOf(d.newEntity())
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}

	resolved := name
	for i := 0; i < eType.NumField(); i++ {
		f := eType.Field(i)
		if !f.IsExported() {
			continue
		}
		if f.Name == name {
			return name
		}
		if resolved == name && jsonFieldName(eType, f.Name) == name {
			resolved = f.Name
		}
	}
	return resolved
}

// isNumericKind reports whether a struct field's kind is ordered numerically
// rather than lexicographically, which is what makes New register its index
// with numeric terms. Signed, unsigned and floating-point kinds all qualify;
// bool and string do not.
func isNumericKind(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	default:
		return false
	}
}

var (
	jsonMarshalerType = reflect.TypeFor[json.Marshaler]()
	textMarshalerType = reflect.TypeFor[encoding.TextMarshaler]()
)

// hasNumericTerms reports whether New registers the index over a field of
// type t with numeric terms (kvstore.EntityIndex.Numeric): a numeric kind
// whose stored form is the number itself.
//
// A numeric kind that marshals itself -- json.Marshaler or
// encoding.TextMarshaler, on the value or its pointer -- is excluded. What
// reaches the index is whatever that method writes, often a name, and a
// numeric index skips every value that is not a number, so the field would
// silently drop out of its own index.
func hasNumericTerms(t reflect.Type) bool {
	if t == nil || !isNumericKind(t.Kind()) {
		return false
	}
	pt := reflect.PointerTo(t)
	return !pt.Implements(jsonMarshalerType) && !pt.Implements(textMarshalerType)
}

// isTimeType reports whether t is time.Time or *time.Time. An index over such
// a field holds the time's JSON text, which does not sort in time order and
// differs between two offsets of one instant, so no time value is looked up
// in it.
func isTimeType(t reflect.Type) bool {
	return t == reflect.TypeFor[time.Time]() || t == reflect.TypeFor[*time.Time]()
}

// answersByScan reports whether an index verb asked about values of fieldName
// must scan the records: the field is an indexed time and a value is a time.
// Any other value, such as the stored text itself, still goes to the index,
// and so does every value over a store that refused the indexes.
func (d *genericDAO[E]) answersByScan(fieldName string, values ...interface{}) bool {
	if d.indexesUnsupported || !slices.ContainsFunc(values, func(v interface{}) bool {
		return isTimeType(reflect.TypeOf(v)) && !isNilValue(v)
	}) {
		return false
	}
	eType := reflect.TypeOf(d.newEntity())
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}
	f, ok := eType.FieldByName(fieldName)
	return ok && f.Tag.Get("index") != "" && isTimeType(f.Type)
}

// scanKeys returns the storage keys of the entities that satisfy predicates,
// reading every record.
func (d *genericDAO[E]) scanKeys(ctx context.Context, predicates ...planner.Predicate) ([][]byte, error) {
	evaluator, err := planner.NewEntityEvaluator(reflect.TypeOf(d.newEntity()))
	if err != nil {
		return nil, err
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	var keys [][]byte
	err = d.store.Scan(ctx, d.prefixKey(), func(key string, value []byte) error {
		entity := d.newEntity()
		if err := d.codec.Unmarshal(value, &entity); err != nil {
			return nil // skip malformed entities, as fullScan does
		}
		if evaluator.Matches(entity, predicates) {
			keys = append(keys, []byte(key))
		}
		d.discard(entity)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return keys, nil
}

// buildCatalog constructs a planner.IndexCatalog from the DAO's
// entity struct tags. Index definitions are derived from struct fields
// tagged with `index:"true"` or `index:"unique"`, which were already
// parsed and registered at DAO construction time.
func (d *genericDAO[E]) buildCatalog() planner.IndexCatalog {
	// A store that refused registration maintains nothing of that kind, so
	// it can answer nothing of that kind. Advertising the entity's struct-tag
	// indexes to the planner anyway is what produced the silent empty result:
	// the plan routed to KVStore.QueryIndex, the store returned no keys, and
	// the query reported success. Omitting them makes the plan a full scan —
	// slower, and correct.
	//
	// The two kinds are filtered independently because a store can serve one
	// and not the other: lifecycle.kvStoreAdapter has real single-field
	// indexes through the engine and no compound verb at all. Suppressing
	// both on a compound refusal would throw away a working index; keeping
	// compound on a compound refusal routes the planner into a method that
	// errors, where a full scan would have answered.
	if d.indexesUnsupported && d.compoundIndexesUnsupported {
		return planner.NewStaticCatalog(nil)
	}

	entity := d.newEntity()
	eType := reflect.TypeOf(entity)
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}

	var infos []planner.IndexInfo

	// Single-field indexes from struct tags.
	if !d.indexesUnsupported {
		for i := 0; i < eType.NumField(); i++ {
			f := eType.Field(i)
			indexTag := f.Tag.Get("index")
			if indexTag == "" {
				continue
			}

			// A numeric field is advertised like any other: New registered
			// its index with numeric terms (hasNumericTerms), so a range
			// plan over it scans in numeric order and "10" sorts after "2".
			// FieldType carries the kind, which is how the planner knows not
			// to answer a text prefix from it.
			//
			// A numeric kind that marshals itself is the exception. Its
			// index holds text terms, whose order is not the kind's, while
			// FieldType tells the planner the field is a number; it stays
			// unadvertised and its queries run as full scans.
			if isNumericKind(f.Type.Kind()) && !hasNumericTerms(f.Type) {
				continue
			}
			// A time field's index holds JSON text (isTimeType).
			if isTimeType(f.Type) {
				continue
			}

			unique := indexTag == "unique"
			infos = append(infos, planner.IndexInfo{
				Name:      d.indexName(f.Name),
				FieldName: f.Name,
				Unique:    unique,
				FieldType: f.Type.Kind().String(),
			})
		}
	}

	// Compound indexes from CompoundIndexRegisterer interface.
	if cr, ok := any(entity).(index.CompoundIndexRegisterer); ok && !d.compoundIndexesUnsupported {
		for _, def := range cr.CompoundIndexes() {
			// The name must match what New registered, or the planner routes
			// a query to an index nobody created.
			idxName := d.compoundIndexName(def.Fields)

			// Resolve field types from the struct. A compound index with ANY
			// numeric member is not advertised: kvstore.EntityIndex carries
			// no per-member value type, so a store builds every member as
			// text, and text order is not numeric order -- a range plan on
			// the numeric member would miss "10" from `>= 2`.
			//
			// A time member is not served either (isTimeType), so the index is
			// advertised by the fields before its first one.
			fieldTypes := make([]string, len(def.Fields))
			numeric := false
			served := len(def.Fields)
			for i, fieldName := range def.Fields {
				if sf, found := eType.FieldByName(fieldName); found {
					fieldTypes[i] = sf.Type.Kind().String()
					numeric = numeric || isNumericKind(sf.Type.Kind())
					if isTimeType(sf.Type) {
						served = min(served, i)
					}
				} else {
					fieldTypes[i] = "string"
				}
			}
			if numeric || served < min(len(def.Fields), 2) {
				continue
			}

			infos = append(infos, planner.IndexInfo{
				Name:       idxName,
				FieldNames: def.Fields[:served],
				Unique:     def.Unique && served == len(def.Fields),
				FieldTypes: fieldTypes[:served],
			})
		}
	}

	return planner.NewStaticCatalog(infos)
}

// filterToPredicate converts a DAO filter to a planner.Predicate.
func filterToPredicate(f filter) planner.Predicate {
	pred := planner.Predicate{
		Field: f.field,
		Op:    filterOpToPlanner(f.op),
		Value: f.value,
	}
	if f.op == FilterBetween {
		pred.ValueEnd = f.end
	}
	if f.op == FilterIn {
		pred.Values = f.values
	}
	return pred
}

// filterOpToPlanner maps a FilterOp to a planner.Op.
var filterOpToPlannerMap = map[FilterOp]planner.Op{
	FilterEq:      planner.OpEq,
	FilterNeq:     planner.OpNeq,
	FilterGt:      planner.OpGt,
	FilterGte:     planner.OpGte,
	FilterLt:      planner.OpLt,
	FilterLte:     planner.OpLte,
	FilterIn:      planner.OpIn,
	FilterBetween: planner.OpBetween,
	FilterPrefix:  planner.OpPrefix,
}

// filterOpToPlanner converts a FilterOp to planner.Op using map dispatch.
func filterOpToPlanner(op FilterOp) planner.Op {
	if p, ok := filterOpToPlannerMap[op]; ok {
		return p
	}
	return planner.OpEq
}
