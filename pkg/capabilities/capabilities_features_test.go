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

package capabilities

import "testing"

// optionalFeatureCases maps every optional feature key to a getter for
// its corresponding Capabilities struct field.
var optionalFeatureCases = []struct {
	feature string
	field   func(Capabilities) bool
}{
	{"timeSeries", func(c Capabilities) bool { return c.TimeSeries }},
	{"vector", func(c Capabilities) bool { return c.Vector }},
	{"sql", func(c Capabilities) bool { return c.SQL }},
	{"mysql", func(c Capabilities) bool { return c.MySQL }},
	{"pgsql", func(c Capabilities) bool { return c.PostgreSQL }},
	{"etcd", func(c Capabilities) bool { return c.Etcd }},
	{"fts", func(c Capabilities) bool { return c.FTS }},
}

func TestRegisterOptionalFeature(t *testing.T) {
	for _, tc := range optionalFeatureCases {
		t.Run(tc.feature, func(t *testing.T) {
			Reset()
			Register(tc.feature)

			caps := Get()
			if !tc.field(caps) {
				t.Errorf("expected %s field to be true after registration", tc.feature)
			}
			if !Has(tc.feature) {
				t.Errorf("expected Has(%s) to return true", tc.feature)
			}

			// Every other optional feature must remain false.
			for _, other := range optionalFeatureCases {
				if other.feature == tc.feature {
					continue
				}
				if other.field(caps) {
					t.Errorf("expected %s field to remain false when only %s is registered", other.feature, tc.feature)
				}
			}
		})
	}
}

func TestUnregisteredOptionalFeature(t *testing.T) {
	for _, tc := range optionalFeatureCases {
		t.Run(tc.feature, func(t *testing.T) {
			Reset()

			caps := Get()
			if tc.field(caps) {
				t.Errorf("expected %s field to be false without registration", tc.feature)
			}
			if Has(tc.feature) {
				t.Errorf("expected Has(%s) to return false without registration", tc.feature)
			}
		})
	}
}

func TestResetClearsOptionalFeature(t *testing.T) {
	for _, tc := range optionalFeatureCases {
		t.Run(tc.feature, func(t *testing.T) {
			Register(tc.feature)
			Reset()

			caps := Get()
			if tc.field(caps) {
				t.Errorf("expected %s field to be false after Reset", tc.feature)
			}
			if Has(tc.feature) {
				t.Errorf("expected Has(%s) to be false after Reset", tc.feature)
			}
		})
	}
}
