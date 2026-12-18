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

// Tests for Options.DeferAdvertise (SPEC row 78, go-qrdb#1777 F18): a boot
// restore keeps the trust-anchor advertisement off until the restore has
// ended, and the caller releases it with ResumeAdvertiser. Both assertions
// are against the live port: nothing accepts a connection while deferred,
// and the released listener is dialled.
package clusterenroll

import (
	"bytes"
	"context"
	"net"
	"strconv"
	"testing"
	"time"
)

// assertNotListening fails the test when anything accepts a TCP connection
// on 127.0.0.1:port.
func assertNotListening(t *testing.T, port int) {
	t.Helper()
	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err == nil {
		_ = conn.Close()
		t.Fatalf("%s accepted a connection while the advertisement is deferred: "+
			"a trust anchor is advertised before the restore has ended", addr)
	}
}

// A first node's first boot (Resolve path 5) under DeferAdvertise generates
// and persists its CA and role but advertises nothing; ResumeAdvertiser then
// brings the listener up from the recorded role.
func TestResolve_DeferAdvertise_FirstBootAdvertisesOnlyWhenReleased(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	opts := firstNodeOpts(t, dir, port)
	opts.DeferAdvertise = true

	mat, adv, err := Resolve(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("deferred boot: %v", err)
	}
	if adv != nil {
		adv.Stop()
		t.Fatal("Resolve started the advertiser although DeferAdvertise is set")
	}
	if mat == nil || len(mat.CACertPEM) == 0 {
		t.Fatal("the deferred boot returned no CA material")
	}
	assertNotListening(t, port)

	released, err := ResumeAdvertiser(opts, mat, discardLogger())
	if err != nil {
		t.Fatalf("release the deferred advertisement: %v", err)
	}
	if released == nil {
		t.Fatal("ResumeAdvertiser returned no advertiser: the deferred first " +
			"node recorded no role, so it never advertises after its restore")
	}
	t.Cleanup(released.Stop)
	dialable(t, released)
}

// A first node's later boot (Resolve path 2, cached material) under
// DeferAdvertise advertises nothing; the released listener comes back on
// the same responder key the first boot advertised.
func TestResolve_DeferAdvertise_CachedBootAdvertisesOnlyWhenReleased(t *testing.T) {
	dir := t.TempDir()
	port := freePort(t)
	opts := firstNodeOpts(t, dir, port)

	_, adv1, err := Resolve(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("boot 1: %v", err)
	}
	servesNoise := dialable(t, adv1)
	p256Key1 := append([]byte(nil), adv1.P256PublicKey()...)
	noiseKey1 := append([]byte(nil), adv1.NoisePublicKey()...)
	adv1.Stop()

	opts.DeferAdvertise = true
	mat, adv2, err := Resolve(context.Background(), opts, discardLogger())
	if err != nil {
		t.Fatalf("deferred boot 2: %v", err)
	}
	if adv2 != nil {
		adv2.Stop()
		t.Fatal("Resolve resumed the advertiser although DeferAdvertise is set")
	}
	assertNotListening(t, port)

	released, err := ResumeAdvertiser(opts, mat, discardLogger())
	if err != nil {
		t.Fatalf("release the deferred advertisement: %v", err)
	}
	if released == nil {
		t.Fatal("ResumeAdvertiser returned no advertiser for a first node")
	}
	t.Cleanup(released.Stop)
	if dialable(t, released) != servesNoise {
		t.Fatal("the released listener disagrees with boot 1 about serving Noise")
	}
	if !bytes.Equal(p256Key1, released.P256PublicKey()) {
		t.Error("the released listener came back on a DIFFERENT P-256 responder key")
	}
	if servesNoise && !bytes.Equal(noiseKey1, released.NoisePublicKey()) {
		t.Error("the released listener came back on a DIFFERENT Noise static key")
	}
}
