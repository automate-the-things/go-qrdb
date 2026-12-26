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

import (
	"sync"
	"testing"
)

func TestRegisterIdempotent(t *testing.T) {
	Reset()
	Register("timeSeries")
	Register("timeSeries")
	Register("timeSeries")

	caps := Get()
	if !caps.TimeSeries {
		t.Error("expected TimeSeries to be true after duplicate registrations")
	}
	if !Has("timeSeries") {
		t.Error("expected Has(timeSeries) to return true after duplicate registrations")
	}
}

func TestHasUnregisteredFeature(t *testing.T) {
	Reset()
	if Has("nonexistent") {
		t.Error("expected Has(nonexistent) to return false")
	}
}

func TestConcurrentRegistration(t *testing.T) {
	Reset()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			Register("timeSeries")
		}()
		go func() {
			defer wg.Done()
			Register("vector")
		}()
	}
	wg.Wait()

	caps := Get()
	if !caps.TimeSeries {
		t.Error("expected TimeSeries to be true after concurrent registration")
	}
	if !caps.Vector {
		t.Error("expected Vector to be true after concurrent registration")
	}
}

// TestRegisterAllOptionalFeatures registers every optional feature at once;
// TestRegisterOptionalFeature covers each one registered alone.
func TestRegisterAllOptionalFeatures(t *testing.T) {
	Reset()
	for _, tc := range optionalFeatureCases {
		Register(tc.feature)
	}

	caps := Get()
	for _, tc := range optionalFeatureCases {
		if !tc.field(caps) {
			t.Errorf("expected %s field to be true", tc.feature)
		}
		if !Has(tc.feature) {
			t.Errorf("expected Has(%s) to return true", tc.feature)
		}
	}
}

func TestConcurrentGetAndRegister(t *testing.T) {
	Reset()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(3)
		go func() {
			defer wg.Done()
			Register("timeSeries")
		}()
		go func() {
			defer wg.Done()
			_ = Get()
		}()
		go func() {
			defer wg.Done()
			_ = Has("timeSeries")
		}()
	}
	wg.Wait()

	caps := Get()
	if !caps.TimeSeries {
		t.Error("expected TimeSeries to be true after concurrent operations")
	}
}
