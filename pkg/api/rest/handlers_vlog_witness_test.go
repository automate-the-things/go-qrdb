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

//go:build qrdb_vlog

package rest

import (
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog/vlogtest"
)

const witnessOtherTenant = "globex"

// witness is a node that watches one log for vlogRESTTenant, asked over
// add-checkpoint through the authorization middleware.
type witness struct {
	roles role.RoleServicer
	svc   service.LogService
	log   *vlogtest.Log
	watch vlog.Watch
}

// newWitness watches a log of five entries.
func newWitness(t *testing.T) *witness {
	t.Helper()
	n := &witness{
		roles: authtest.BuiltInRoles(t, vlogRESTTenant, witnessOtherTenant),
		svc:   servicetest.NewLogService(t),
		log:   vlogtest.NewLog(t, "log.example.com", "a", "b", "c", "d", "e"),
	}
	w, err := n.svc.CreateWatch(tenant.WithTenantID(context.Background(), vlogRESTTenant), &service.CreateWatchRequest{Watch: n.log.Watch(
		vlog.WatchCosigner{Name: "node.example.com/pq"},
		vlog.WatchCosigner{Name: "node.example.com/ed", Type: vlog.SignatureEd25519},
	)})
	if err != nil {
		t.Fatalf("CreateWatch: %v", err)
	}
	n.watch = *w
	return n
}

// addCheckpointBody is the body of c2sp.org/tlog-witness.
func addCheckpointBody(old uint64, proof [][]byte, checkpoint []byte) string {
	var b strings.Builder
	fmt.Fprintf(&b, "old %d\n", old)
	for _, h := range proof {
		b.WriteString(base64.StdEncoding.EncodeToString(h) + "\n")
	}
	b.WriteString("\n")
	b.Write(checkpoint)
	return b.String()
}

// ask sends body to add-checkpoint as an Operator of the watch's tenant.
func (n *witness) ask(t *testing.T, body string) *httptest.ResponseRecorder {
	t.Helper()
	return n.askAs(t, vlogRESTTenant, role.RoleNameOperator, body)
}

func (n *witness) askAs(t *testing.T, tenantID, roleName, body string) *httptest.ResponseRecorder {
	t.Helper()
	rt := vlogRouteNamed(t, "add-checkpoint")
	rt.body = body
	return serveVlogIn(t, n.roles, tenantID, roleName, rt, n.svc)
}

// grow has the node cosign the log at size from old, and verifies the lines.
func (n *witness) grow(t *testing.T, old, size uint64) {
	t.Helper()
	var proof [][]byte
	if old > 0 {
		proof = n.log.Consistency(t, old, size)
	}
	note := n.log.Checkpoint(t, size)
	rec := n.ask(t, addCheckpointBody(old, proof, note))
	if rec.Code != http.StatusOK {
		t.Fatalf("add-checkpoint %d from %d: status = %d body=%q, want 200", size, old, rec.Code, rec.Body.String())
	}
	vlogtest.VerifyCosigned(t, n.watch, note, rec.Body.Bytes())
}

// TestTlogWitness_AddCheckpoint grows a log from the empty tree and asks again
// at the same size: each answer is the signature lines of both keys, and
// nothing else.
func TestTlogWitness_AddCheckpoint(t *testing.T) {
	n := newWitness(t)
	n.grow(t, 0, 0)
	n.grow(t, 0, 3)
	n.grow(t, 3, 3)
	n.grow(t, 3, 5)
}

// TestTlogWitness_StaleSizeAnswersTheKnownSize: an old size other than the last
// cosigned one is 409 with that size alone in the body, which is 0 before the
// first checkpoint.
func TestTlogWitness_StaleSizeAnswersTheKnownSize(t *testing.T) {
	n := newWitness(t)
	stale := func(old uint64, want string) {
		t.Helper()
		rec := n.ask(t, addCheckpointBody(old, nil, n.log.Checkpoint(t, 5)))
		if rec.Code != http.StatusConflict || rec.Body.String() != want || rec.Header().Get("Content-Type") != "text/x.tlog.size" {
			t.Fatalf("old %d: status = %d type = %q body = %q, want 409 text/x.tlog.size %q",
				old, rec.Code, rec.Header().Get("Content-Type"), rec.Body.String(), want)
		}
	}
	stale(2, "0\n")
	n.grow(t, 0, 3)
	stale(0, "3\n")
	stale(5, "3\n")
	n.grow(t, 3, 5)
}

// TestTlogWitness_StaleSizeOfTheLeader: a follower hands the leader's 409 on
// with its type and its body, so a client reads the known size from any node.
func TestTlogWitness_StaleSizeOfTheLeader(t *testing.T) {
	rt := vlogRouteNamed(t, "add-checkpoint")
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if body, err := io.ReadAll(r.Body); err != nil || string(body) != rt.body || r.URL.Path != rt.target {
			w.WriteHeader(http.StatusTeapot)
			return
		}
		w.Header().Set("Content-Type", "text/x.tlog.size")
		w.WriteHeader(http.StatusConflict)
		_, _ = w.Write([]byte("7\n"))
	}))
	defer leader.Close()

	reg := NewPeerAdminRegistry("63002")
	reg.Register("10.0.0.2:63001", leader.URL)
	svc := &recordingLogService{err: &service.NotLeaderError{ShardID: 9, LeaderID: 2, LeaderAddress: "10.0.0.2:63001"}}
	s := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0", WithLogService(svc), WithLeaderForwarding(reg))
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(rt.method, rt.target, strings.NewReader(rt.body)))
	if rec.Code != http.StatusConflict || rec.Body.String() != "7\n" || rec.Header().Get("Content-Type") != "text/x.tlog.size" {
		t.Fatalf("status = %d type = %q body = %q, want the leader's 409", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
}

// TestTlogWitness_Refusals sends each request the protocol refuses to a node
// that cosigned size 3, and shows that none moved it.
func TestTlogWitness_Refusals(t *testing.T) {
	n := newWitness(t)
	n.grow(t, 0, 3)
	log := n.log
	fork := log.WithEntries("a", "x", "c", "d", "e")
	unknown := vlogtest.NewLog(t, "other.example.com", "a", "b", "c", "d", "e")
	stranger := vlogtest.NewLog(t, log.Origin, "a", "b", "c", "d", "e")
	note, proof := log.Checkpoint(t, 5), log.Consistency(t, 3, 5)
	good := addCheckpointBody(3, proof, note)
	hash := base64.StdEncoding.EncodeToString(proof[0])

	for name, c := range map[string]struct {
		body string
		want int
	}{
		"empty body":                {"", http.StatusBadRequest},
		"no old size line":          {strings.TrimPrefix(good, "old 3\n"), http.StatusBadRequest},
		"no size":                   {"old \n\n" + string(note), http.StatusBadRequest},
		"leading zero":              {strings.Replace(good, "old 3", "old 03", 1), http.StatusBadRequest},
		"signed size":               {strings.Replace(good, "old 3", "old +3", 1), http.StatusBadRequest},
		"two spaces":                {strings.Replace(good, "old 3", "old  3", 1), http.StatusBadRequest},
		"size over 64 bits":         {strings.Replace(good, "old 3", "old 18446744073709551616", 1), http.StatusBadRequest},
		"carriage returns":          {strings.ReplaceAll(good, "\n", "\r\n"), http.StatusBadRequest},
		"carriage return in a hash": {strings.Replace(good, hash, hash+"\r", 1), http.StatusBadRequest},
		"hash not base64":           {strings.Replace(good, hash, "!", 1), http.StatusBadRequest},
		"hash without padding":      {strings.Replace(good, hash, strings.TrimRight(hash, "="), 1), http.StatusBadRequest},
		"hash of 31 bytes":          {addCheckpointBody(3, [][]byte{make([]byte, 31)}, note), http.StatusBadRequest},
		"64 proof lines":            {addCheckpointBody(3, zeroHashes(64), note), http.StatusBadRequest},
		"no checkpoint":             {"old 3\n\n", http.StatusBadRequest},
		"unsigned checkpoint":       {addCheckpointBody(3, proof, note[:strings.Index(string(note), "\n\n")+2]), http.StatusBadRequest},
		"old size above the size":   {addCheckpointBody(6, nil, note), http.StatusBadRequest},

		"unknown origin": {addCheckpointBody(0, nil, unknown.Checkpoint(t, 5)), http.StatusNotFound},
		"untrusted key":  {addCheckpointBody(3, proof, stranger.Checkpoint(t, 5)), http.StatusForbidden},

		"63 proof lines":        {addCheckpointBody(3, zeroHashes(63), note), http.StatusUnprocessableEntity},
		"no proof":              {addCheckpointBody(3, nil, note), http.StatusUnprocessableEntity},
		"fork":                  {addCheckpointBody(3, fork.Consistency(t, 3, 5), fork.Checkpoint(t, 5)), http.StatusUnprocessableEntity},
		"fork of the same size": {addCheckpointBody(3, nil, fork.Checkpoint(t, 3)), http.StatusUnprocessableEntity},
	} {
		t.Run(name, func(t *testing.T) {
			rec := n.ask(t, c.body)
			if rec.Code != c.want {
				t.Fatalf("status = %d body=%q, want %d", rec.Code, rec.Body.String(), c.want)
			}
		})
	}
	n.grow(t, 3, 5)
}

// TestTlogWitness_EmptyTreeRefusals: before the first checkpoint, size 0 needs
// the root of the empty tree, and old size 0 an empty proof.
func TestTlogWitness_EmptyTreeRefusals(t *testing.T) {
	n := newWitness(t)
	for name, body := range map[string]string{
		"size 0 with another root":   addCheckpointBody(0, nil, n.log.CheckpointOf(t, 0, make([]byte, 32))),
		"a proof from the empty log": addCheckpointBody(0, zeroHashes(1), n.log.Checkpoint(t, 3)),
	} {
		t.Run(name, func(t *testing.T) {
			if rec := n.ask(t, body); rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("status = %d body=%q, want 422", rec.Code, rec.Body.String())
			}
		})
	}
	n.grow(t, 0, 3)
}

// TestTlogWitness_NeedsThePermissionAndTheTenant: a caller without vlog:cosign
// is refused before the log is looked up, a caller of a second tenant has no
// watch of it, and neither moves the node.
func TestTlogWitness_NeedsThePermissionAndTheTenant(t *testing.T) {
	n := newWitness(t)
	body := addCheckpointBody(0, nil, n.log.Checkpoint(t, 3))
	for _, c := range []struct {
		tenantID, roleName string
		want               int
	}{
		{vlogRESTTenant, role.RoleNameUser, http.StatusForbidden},
		{vlogRESTTenant, role.RoleNameAuditor, http.StatusForbidden},
		{witnessOtherTenant, role.RoleNameUser, http.StatusForbidden},
		{witnessOtherTenant, role.RoleNameOperator, http.StatusNotFound},
		{witnessOtherTenant, role.RoleNameAdmin, http.StatusNotFound},
	} {
		if rec := n.askAs(t, c.tenantID, c.roleName, body); rec.Code != c.want {
			t.Fatalf("%s of %s: status = %d body=%q, want %d", c.roleName, c.tenantID, rec.Code, rec.Body.String(), c.want)
		}
	}
	n.grow(t, 0, 3)
}

// TestTlogWitness_BodyIsBounded: a body over the server's bound is refused
// before the co-signer is asked.
func TestTlogWitness_BodyIsBounded(t *testing.T) {
	svc := &recordingLogService{}
	s := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0", WithLogService(svc))
	s.maxBodyBytes = 64
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/vlog/add-checkpoint", strings.NewReader("old 0\n\n"+strings.Repeat("a", 64))))
	if rec.Code != http.StatusRequestEntityTooLarge || svc.callCount() != 0 {
		t.Fatalf("status = %d after %d call(s), want 413 before any", rec.Code, svc.callCount())
	}
}

// TestTlogWitness_LostKeyIsTheNodesFault: a key the node lost is no answer the
// protocol gives about the log.
func TestTlogWitness_LostKeyIsTheNodesFault(t *testing.T) {
	rt := vlogRouteNamed(t, "add-checkpoint")
	s := NewServer(newDefaultKVSvc(), newDefaultAdminSvc(), ":0", WithLogService(&recordingLogService{err: &vlog.WatchKeyError{}}))
	rec := httptest.NewRecorder()
	s.router.ServeHTTP(rec, httptest.NewRequest(rt.method, rt.target, strings.NewReader(rt.body)))
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d body=%q, want 500", rec.Code, rec.Body.String())
	}
}

func zeroHashes(n int) [][]byte {
	out := make([][]byte, n)
	for i := range out {
		out[i] = make([]byte, 32)
	}
	return out
}
