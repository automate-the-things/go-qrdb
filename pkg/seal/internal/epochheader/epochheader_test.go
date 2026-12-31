// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

package epochheader

import "testing"

func TestEpoch(t *testing.T) {
	if epoch, ok := Epoch([]byte{0, 0, 0, 0, 0, 0, 1, 7, 0xff}); !ok || epoch != 263 {
		t.Fatalf("Epoch = (%d, %v), want (263, true)", epoch, ok)
	}
	if _, ok := Epoch([]byte("short")); ok {
		t.Fatal("Epoch read an epoch from 5 bytes")
	}
}
