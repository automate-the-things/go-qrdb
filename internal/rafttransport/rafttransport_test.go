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

package rafttransport

import "testing"

// TestTransport_FollowsCertificateAndAddress holds Needed to its rule:
// a host alone in its member list has a Raft transport when it holds a
// certificate and can admit a second member, and never otherwise.
func TestTransport_FollowsCertificateAndAddress(t *testing.T) {
	const loopback, routable = "127.0.0.1:63001", "192.0.2.10:63001"
	alone := func(change func(*Inputs)) Inputs {
		in := Inputs{Alone: true, Certificate: true, RaftAddress: loopback, ListenAddress: loopback}
		change(&in)
		return in
	}
	at := func(addr string) Inputs {
		return alone(func(in *Inputs) { in.RaftAddress, in.ListenAddress = addr, addr })
	}
	cases := []struct {
		name string
		in   Inputs
		want bool
	}{
		// Not alone in its list, or joining: as every member of a cluster.
		{"names another node", Inputs{RaftAddress: loopback, ListenAddress: loopback}, true},
		{"joins", Inputs{Alone: true, Joins: true, RaftAddress: loopback, ListenAddress: loopback}, true},
		{"names another node on port 0", Inputs{RaftAddress: "127.0.0.1:0", ListenAddress: loopback}, true},

		// Alone, with a certificate, and able to admit a second member.
		{"signs joins on loopback", alone(func(in *Inputs) { in.SignsJoins = true }), true},
		{"routable IPv4", at(routable), true},
		{"routable IPv6", at("[2001:db8::1]:63001"), true},
		{"host name", at("node-1.example.org:63001"), true},
		{"routable address on a wildcard bind", alone(func(in *Inputs) {
			in.RaftAddress, in.ListenAddress = routable, "0.0.0.0:63001"
		}), true},

		// Alone, without a certificate.
		{"no certificate, routable", alone(func(in *Inputs) {
			in.Certificate, in.RaftAddress, in.ListenAddress = false, routable, routable
		}), false},
		{"no certificate, signs joins", alone(func(in *Inputs) { in.Certificate, in.SignsJoins = false, true }), false},

		// Alone, signing no joins, at an address no other host can dial.
		{"loopback IPv4", at(loopback), false},
		{"another loopback IPv4", at("127.0.0.2:63001"), false},
		{"loopback IPv6", at("[::1]:63001"), false},
		{"loopback IPv4 written as IPv6", at("[::ffff:127.0.0.1]:63001"), false},
		{"localhost", at("LocalHost:63001"), false},
		{"localhost, fully qualified", at("localhost.:63001"), false},
		{"below localhost", at("node.localhost:63001"), false},
		{"unspecified IPv4", at("0.0.0.0:63001"), false},
		{"unspecified IPv6", at("[::]:63001"), false},
		{"no host", at(":63001"), false},

		// Alone, at an address that names no port: it has a transport, which
		// cluster.CheckRaftTransportPort then refuses, only when it signs joins.
		{"routable, port 0", at("192.0.2.10:0"), false},
		{"routable, port 0 with leading zeros", at("192.0.2.10:00"), false},
		{"routable, listens on port 0 with leading zeros", alone(func(in *Inputs) {
			in.RaftAddress, in.ListenAddress = routable, "0.0.0.0:000"
		}), false},
		{"routable, empty port", at("192.0.2.10:"), false},
		{"routable, fixed port with leading zeros", at("192.0.2.10:063001"), true},
		{"routable, port out of range is left to the transport", at("192.0.2.10:65536"), true},
		{"no address", at(""), false},
		{"no port", at("192.0.2.10"), false},
		{"signs joins, port 0", alone(func(in *Inputs) { in.SignsJoins, in.RaftAddress = true, "127.0.0.1:0" }), true},
		{"signs joins, listens on port 0", alone(func(in *Inputs) { in.SignsJoins, in.ListenAddress = true, "127.0.0.1:0" }), true},
	}
	for _, tc := range cases {
		if got := Needed(tc.in); got != tc.want {
			t.Errorf("Needed(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}
