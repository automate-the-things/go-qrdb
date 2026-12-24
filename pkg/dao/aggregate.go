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
	"fmt"
	"reflect"
	"strconv"
)

// AggType identifies an aggregation function.
type AggType uint8

const (
	// AggCount counts the number of entities in each group.
	AggCount AggType = iota + 1

	// AggSum computes the sum of a numeric field.
	AggSum

	// AggAvg computes the average of a numeric field.
	AggAvg

	// AggMin finds the minimum value of a field.
	AggMin

	// AggMax finds the maximum value of a field.
	AggMax
)

// AggFunc defines an aggregation function to apply during query execution.
type AggFunc struct {
	// Type is the aggregation function type.
	Type AggType

	// Field is the struct field name to aggregate. Empty for AggCount.
	Field string

	// Alias is the result key name in GroupResult.Values.
	Alias string
}

// Count creates an AggFunc that counts entities.
func Count() AggFunc {
	return AggFunc{Type: AggCount, Alias: "count"}
}

// Sum creates an AggFunc that sums a numeric field.
func Sum(field string) AggFunc {
	return AggFunc{Type: AggSum, Field: field, Alias: "sum_" + field}
}

// Avg creates an AggFunc that averages a numeric field.
func Avg(field string) AggFunc {
	return AggFunc{Type: AggAvg, Field: field, Alias: "avg_" + field}
}

// Min creates an AggFunc that finds the minimum of a field.
func Min(field string) AggFunc {
	return AggFunc{Type: AggMin, Field: field, Alias: "min_" + field}
}

// Max creates an AggFunc that finds the maximum of a field.
func Max(field string) AggFunc {
	return AggFunc{Type: AggMax, Field: field, Alias: "max_" + field}
}

// AggregateResult holds the results of an aggregation query.
type AggregateResult struct {
	// Groups contains one entry per group. When no GroupBy is specified,
	// there is a single group with a nil Key.
	Groups []GroupResult
}

// GroupResult holds the aggregated values for a single group.
type GroupResult struct {
	// Key is the group key value. nil when no GroupBy is specified.
	Key interface{}

	// Values maps aggregation aliases to their computed values.
	Values map[string]interface{}
}

// groupState tracks the running aggregation state of a single group.
type groupState struct {
	key   interface{}
	count int64
	accs  []accumulator // one per requested AggFunc, in request order
}

// accumulator tracks the running state of one AggFunc within a group.
type accumulator struct {
	value float64 // the running sum, minimum or maximum, by AggFunc.Type
	seen  bool    // whether a numeric value was added
}

// add folds v into the accumulator as aggType asks.
func (a *accumulator) add(aggType AggType, v float64) {
	switch aggType {
	case AggSum, AggAvg:
		a.value += v
	case AggMin:
		if !a.seen || v < a.value {
			a.value = v
		}
	case AggMax:
		if !a.seen || v > a.value {
			a.value = v
		}
	}
	a.seen = true
}

// GroupBy sets the grouping field for aggregation queries.
// Must be called before Aggregate.
func (q *QueryBuilder[E]) GroupBy(field string) *QueryBuilder[E] {
	q.groupByField = field
	return q
}

// Aggregate executes the query with aggregation functions applied.
// Returns AggregateResult containing grouped results. When GroupBy
// is set, results are grouped by the specified field; otherwise a
// single group contains the aggregate of all matching entities. Each
// function is computed independently of the others in the call.
//
// Usage:
//
//	result, err := dao.Find(ctx).
//	    Where("IsRead = ?", false).
//	    GroupBy("ConversationID").
//	    Aggregate(Count())
func (q *QueryBuilder[E]) Aggregate(aggs ...AggFunc) (AggregateResult, error) {
	if q.err != nil {
		return AggregateResult{}, q.err
	}

	// Execute the base query to get matching entities.
	entities, err := q.executeQuery()
	if err != nil {
		return AggregateResult{}, err
	}

	groups := make(map[string]*groupState)
	groupOrder := make([]*groupState, 0) // preserve insertion order

	for _, entity := range entities {
		groupKey := ""
		var groupVal interface{}

		if q.groupByField != "" {
			groupVal = extractFieldValue(entity, q.groupByField)
			groupKey = fmt.Sprint(groupVal)
		}

		group, exists := groups[groupKey]
		if !exists {
			group = &groupState{key: groupVal, accs: make([]accumulator, len(aggs))}
			groups[groupKey] = group
			groupOrder = append(groupOrder, group)
		}

		group.count++

		for i, agg := range aggs {
			if agg.Field == "" {
				continue
			}
			if v, ok := toFloat64(extractFieldValue(entity, agg.Field)); ok {
				group.accs[i].add(agg.Type, v)
			}
		}
	}

	// Build results.
	result := AggregateResult{
		Groups: make([]GroupResult, 0, len(groupOrder)),
	}

	for _, group := range groupOrder {
		values := make(map[string]interface{}, len(aggs))

		for i, agg := range aggs {
			acc := group.accs[i]
			switch agg.Type {
			case AggCount:
				values[agg.Alias] = group.count
			case AggSum:
				values[agg.Alias] = acc.value
			case AggAvg:
				values[agg.Alias] = acc.value / float64(group.count)
			case AggMin, AggMax:
				if acc.seen {
					values[agg.Alias] = acc.value
				}
			}
		}

		result.Groups = append(result.Groups, GroupResult{
			Key:    group.key,
			Values: values,
		})
	}

	return result, nil
}

// extractFieldValue extracts a field value from an entity using reflection.
func extractFieldValue(entity interface{}, fieldName string) interface{} {
	v := reflect.ValueOf(entity)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	f := v.FieldByName(fieldName)
	if !f.IsValid() {
		return nil
	}
	return f.Interface()
}

// toFloat64 attempts to convert an interface value to float64.
func toFloat64(val interface{}) (float64, bool) {
	if val == nil {
		return 0, false
	}
	switch v := val.(type) {
	case float64:
		return v, true
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case string:
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0, false
		}
		return f, true
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}
