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

package protection_test

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/protection"
)

// keyMaterialFields returns the path of every field reachable from typ that
// could carry key material: a byte slice or array, or an interface, which can
// hold one.
func keyMaterialFields(typ reflect.Type, path string, seen map[reflect.Type]bool) []string {
	switch typ.Kind() {
	case reflect.Interface:
		return []string{path}
	case reflect.Slice, reflect.Array:
		if typ.Elem().Kind() == reflect.Uint8 {
			return []string{path}
		}
		return keyMaterialFields(typ.Elem(), path+"[]", seen)
	case reflect.Pointer:
		return keyMaterialFields(typ.Elem(), path, seen)
	case reflect.Map:
		return append(keyMaterialFields(typ.Key(), path+"[key]", seen),
			keyMaterialFields(typ.Elem(), path+"[value]", seen)...)
	case reflect.Struct:
		if seen[typ] {
			return nil
		}
		seen[typ] = true
		var found []string
		for i := range typ.NumField() {
			field := typ.Field(i)
			found = append(found, keyMaterialFields(field.Type, path+"."+field.Name, seen)...)
		}
		return found
	}
	return nil
}

// TestReport_NoKeyMaterialFieldTypes: no field a Report reaches is a byte
// slice or array, so a report cannot carry a key. The walk is first shown to
// find each such field in a type that has them.
func TestReport_NoKeyMaterialFieldTypes(t *testing.T) {
	type inner struct{ Digest [32]byte }
	type planted struct {
		Key    []byte
		Nested *inner
		Shares [][]byte
		ByName map[string][]byte
		Any    any
		Name   string
	}
	require.Equal(t, []string{"P.Key", "P.Nested.Digest", "P.Shares[]", "P.ByName[value]", "P.Any"},
		keyMaterialFields(reflect.TypeFor[planted](), "P", map[reflect.Type]bool{}))

	require.Empty(t, keyMaterialFields(reflect.TypeFor[protection.Report](), "Report", map[reflect.Type]bool{}))
}
