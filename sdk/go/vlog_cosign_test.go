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

package sdk_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// cosignLog is the log the tests cosign.
const cosignLog = "ledger"

// witness is a co-signer in memory that keeps the last checkpoint it signed
// and refuses a request from another size, as a node does.
type witness struct {
	key     vlog.CosignerKey
	private ed25519.PrivateKey

	mu       sync.Mutex
	cosigner *vlog.Cosigner
	asked    []uint64
}

func newWitness(t *testing.T, name string) *witness {
	t.Helper()
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return &witness{
		key:     vlog.CosignerKey{Name: name, Type: vlog.SignatureEd25519, Party: name, PublicKey: pub},
		private: private,
	}
}

func (w *witness) VlogCosign(_ context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.asked = append(w.asked, req.OldSize)
	if last, _, _ := w.cosigner.Last(); last != req.OldSize {
		return nil, &vlog.StaleCheckpointError{Size: last}
	}
	note, err := w.cosigner.Sign(req.Checkpoint, req.Consistency, time.Now())
	if err != nil {
		return nil, err
	}
	return &vlogwire.CosignResult{Signatures: bytes.TrimPrefix(note, req.Checkpoint)}, nil
}

// ServeHTTP answers add-checkpoint to a caller with the token "secret".
func (w *witness) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/vlog/add-checkpoint" || r.Header.Get("Authorization") != "Bearer secret" {
		http.Error(rw, "no", http.StatusUnauthorized)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	oldSize, consistency, checkpoint, err := vlog.ParseAddCheckpoint(body)
	if err != nil {
		http.Error(rw, err.Error(), http.StatusBadRequest)
		return
	}
	res, err := w.VlogCosign(r.Context(), &vlogwire.CosignRequest{Checkpoint: checkpoint, OldSize: oldSize, Consistency: consistency})
	var stale *vlog.StaleCheckpointError
	switch {
	case errors.As(err, &stale):
		rw.Header().Set("Content-Type", "text/x.tlog.size")
		rw.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(rw, strconv.FormatUint(stale.Size, 10)+"\n")
	case err != nil:
		http.Error(rw, err.Error(), http.StatusUnprocessableEntity)
	default:
		_, _ = rw.Write(res.Signatures)
	}
}

// cosignerFunc is a co-signer that is one function.
type cosignerFunc func(ctx context.Context) (*vlogwire.CosignResult, error)

func (f cosignerFunc) VlogCosign(ctx context.Context, _ *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	return f(ctx)
}

// newCosignedLog returns a node with an empty log that witnesses cosign.
func newCosignedLog(t *testing.T, threshold int, witnesses ...*witness) transport.VlogClient {
	t.Helper()
	tr, err := embedded.New(newMockKVService(), &mockAdminService{}, embedded.WithLogService(servicetest.NewLogService(t)))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	req := &vlogwire.CreateRequest{Log: cosignLog, Origin: servicetest.LogOrigin, SigningKeyType: vlog.SignatureEd25519, CosignThreshold: threshold}
	for _, w := range witnesses {
		req.Cosigners = append(req.Cosigners, w.key)
	}
	created, err := tr.VlogCreate(context.Background(), req)
	if err != nil {
		t.Fatalf("VlogCreate: %v", err)
	}
	note := growCosignedLog(t, tr, "first")
	checkpoint, err := vlog.ParseCheckpoint(note)
	if err != nil {
		t.Fatalf("ParseCheckpoint: %v", err)
	}
	for _, w := range witnesses {
		w.cosigner, err = vlog.NewCosigner(w.key.Name, w.private,
			vlog.Descriptor{Origin: servicetest.LogOrigin, Keys: []vlog.HeadKey{{Version: created.Key.Version, PublicKey: created.Key.PublicKey}}}, checkpoint.Signatures[0].KeyName)
		if err != nil {
			t.Fatalf("NewCosigner: %v", err)
		}
	}
	return tr
}

// growCosignedLog appends entries, signs the head and returns the checkpoint.
func growCosignedLog(t *testing.T, log transport.VlogClient, entries ...string) []byte {
	t.Helper()
	req := &vlogwire.AppendRequest{Log: cosignLog}
	for _, e := range entries {
		req.Entries = append(req.Entries, []byte(e))
	}
	if _, err := log.VlogAppend(context.Background(), req); err != nil {
		t.Fatalf("VlogAppend: %v", err)
	}
	signed, err := log.VlogSignHead(context.Background(), &vlogwire.LogRequest{Log: cosignLog})
	if err != nil {
		t.Fatalf("VlogSignHead: %v", err)
	}
	return signed.Checkpoint
}

func TestCosignHead_AsksEachCosignerAndHandsTheLinesIn(t *testing.T) {
	near, far := newWitness(t, "near.example.com"), newWitness(t, "far.example.org")
	log := newCosignedLog(t, 2, near, far)
	server := httptest.NewTLSServer(far)
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	overHTTP, err := sdk.NewHTTPCosigner(sdk.HTTPCosignerConfig{URL: server.URL + "/vlog", Token: "secret", TLS: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS13}})
	if err != nil {
		t.Fatalf("NewHTTPCosigner: %v", err)
	}
	req := sdk.CosignHeadRequest{Log: cosignLog, Cosigners: []sdk.VlogCosignTarget{{Name: "near", Cosigner: near}, {Name: "far", Cosigner: overHTTP}}}

	// The second round starts from what the first one signed, so each
	// co-signer asks for a proof.
	for _, size := range []uint64{1, 3} {
		if size > 1 {
			growCosignedLog(t, log, "second", "third")
		}
		res, err := sdk.CosignHead(context.Background(), log, req)
		if err != nil {
			t.Fatalf("CosignHead at size %d: %v", size, err)
		}
		if res.Size != size || res.Report.Size != size || !res.Report.Cosigned || len(res.Report.Cosignatures) != 2 {
			t.Fatalf("CosignHead = size %d, report %+v; want size %d cosigned by both", res.Size, res.Report, size)
		}
		for i, want := range []sdk.CosignAnswer{{Name: "near", Stored: []string{near.key.Name}}, {Name: "far", Stored: []string{far.key.Name}}} {
			if got := res.Answers[i]; got.Err != nil || got.Name != want.Name || !slices.Equal(got.Stored, want.Stored) {
				t.Errorf("answer %d = %+v, want %+v", i, got, want)
			}
		}
		head, err := log.VlogHead(context.Background(), &vlogwire.HeadRequest{Log: cosignLog, Cosigned: true})
		if err != nil || head.CheckpointSize != size {
			t.Fatalf("newest cosigned head = %+v, %v; want size %d", head, err, size)
		}
	}
	for _, w := range []*witness{near, far} {
		if want := []uint64{0, 0, 1}; !slices.Equal(w.asked, want) {
			t.Errorf("%s was asked from sizes %v, want %v", w.key.Name, w.asked, want)
		}
	}
}

// TestCosignHead_AgainAtTheSameHead asks a co-signer whose line the log already
// has: after a round that fell short, the caller runs the same request again.
func TestCosignHead_AgainAtTheSameHead(t *testing.T) {
	near, far := newWitness(t, "near.example.com"), newWitness(t, "far.example.org")
	log := newCosignedLog(t, 2, near, far)
	req := sdk.CosignHeadRequest{Log: cosignLog, Cosigners: []sdk.VlogCosignTarget{{Name: "near", Cosigner: near}}}
	first, err := sdk.CosignHead(context.Background(), log, req)
	if err != nil || first.Answers[0].Err != nil || first.Report.Cosigned || len(first.Report.Cosignatures) != 1 {
		t.Fatalf("CosignHead = %+v, %v; want one line, short of the threshold", first, err)
	}

	req.Cosigners = append(req.Cosigners, sdk.VlogCosignTarget{Name: "far", Cosigner: far})
	again, err := sdk.CosignHead(context.Background(), log, req)
	if err != nil {
		t.Fatalf("CosignHead again: %v", err)
	}
	for _, answer := range again.Answers {
		if answer.Err != nil || len(answer.Stored) != 1 {
			t.Errorf("answer = %+v, want its line stored", answer)
		}
	}
	if !again.Report.Cosigned || len(again.Report.Cosignatures) != 2 {
		t.Errorf("report = %+v, want it cosigned by both", again.Report)
	}
	if !bytes.Equal(again.Checkpoint, first.Checkpoint) {
		t.Errorf("the second round sent\n%s\nwant what the first one sent\n%s", again.Checkpoint, first.Checkpoint)
	}
}

func TestCosignHead_OneCosignerDownIsReported(t *testing.T) {
	up, other := newWitness(t, "up.example.com"), newWitness(t, "other.example.com")
	stranger := newWitness(t, "stranger.example.com")
	log := newCosignedLog(t, 1, up, other)
	stranger.cosigner = other.cosigner

	server := httptest.NewServer(http.NotFoundHandler())
	server.Close()
	closed, err := sdk.NewHTTPCosigner(sdk.HTTPCosignerConfig{URL: server.URL})
	if err != nil {
		t.Fatalf("NewHTTPCosigner: %v", err)
	}
	refusal := errors.New("not today")
	answers := func(lines string) cosignerFunc {
		return func(context.Context) (*vlogwire.CosignResult, error) {
			return &vlogwire.CosignResult{Signatures: []byte(lines)}, nil
		}
	}
	isAnswerError := func(err error) bool {
		var answer *sdk.VlogCosignerAnswerError
		return errors.As(err, &answer)
	}
	cases := []struct {
		name     string
		cosigner sdk.VlogCosigner
		cause    func(error) bool
	}{
		{"closed", closed, func(err error) bool { return err != nil && !isAnswerError(err) }},
		{"refuses", cosignerFunc(func(context.Context) (*vlogwire.CosignResult, error) { return nil, refusal }), func(err error) bool { return errors.Is(err, refusal) }},
		{"hangs", cosignerFunc(func(ctx context.Context) (*vlogwire.CosignResult, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}), func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }},
		{"always stale", &restless{}, func(err error) bool {
			var stale *vlog.StaleCheckpointError
			return errors.As(err, &stale)
		}},
		{"no line", answers(""), isAnswerError},
		{"another note", answers("x\n\n— up.example.com AAAAAAA=\n"), isAnswerError},
		{"unlisted key", answers("— stranger.example.com " + strings.Repeat("A", 100) + "\n"), func(err error) bool {
			var line *sdk.VlogLineRefusedError
			var unknown *vlog.UnknownCosignerError
			return errors.As(err, &line) && line.Key == "stranger.example.com" && errors.As(err, &unknown)
		}},
		{"up", up, func(err error) bool { return err == nil }},
	}
	req := sdk.CosignHeadRequest{Log: cosignLog, Timeout: 2 * time.Second}
	for _, c := range cases {
		req.Cosigners = append(req.Cosigners, sdk.VlogCosignTarget{Name: c.name, Cosigner: c.cosigner})
	}

	res, err := sdk.CosignHead(context.Background(), log, req)
	if err != nil {
		t.Fatalf("CosignHead: %v", err)
	}
	for i, c := range cases {
		if got := res.Answers[i]; got.Name != c.name || !c.cause(got.Err) {
			t.Errorf("answer of %q = %+v, not the cause wanted", c.name, got)
		}
	}
	if !res.Report.Cosigned || len(res.Report.Cosignatures) != 1 || res.Report.Cosignatures[0].Cosigner != up.key.Name {
		t.Fatalf("report = %+v, want it cosigned by %s alone", res.Report, up.key.Name)
	}
}

// restless is a co-signer whose last size is never the one it is asked from.
type restless struct{ asked int }

func (r *restless) VlogCosign(_ context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	r.asked++
	if r.asked > 10 {
		return nil, errors.New("asked without a bound")
	}
	return nil, &vlog.StaleCheckpointError{Size: 1 - req.OldSize}
}

func TestCosignHead_NothingToCosign(t *testing.T) {
	ctx := context.Background()
	log := newCosignedLog(t, 0)
	var noCosigners *sdk.VlogNoCosignersError
	if _, err := sdk.CosignHead(ctx, log, sdk.CosignHeadRequest{Log: cosignLog}); !errors.As(err, &noCosigners) || noCosigners.Log != cosignLog {
		t.Errorf("CosignHead of a log without co-signers = %v, want *VlogNoCosignersError", err)
	}
	if _, err := log.VlogCreate(ctx, &vlogwire.CreateRequest{Log: "empty", Origin: "db.example.com/empty", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("VlogCreate: %v", err)
	}
	var noCheckpoint *sdk.VlogNoCheckpointError
	if _, err := sdk.CosignHead(ctx, log, sdk.CosignHeadRequest{Log: "empty"}); !errors.As(err, &noCheckpoint) || noCheckpoint.Log != "empty" {
		t.Errorf("CosignHead of a log without a checkpoint = %v, want *VlogNoCheckpointError", err)
	}
	if _, err := sdk.CosignHead(ctx, log, sdk.CosignHeadRequest{Log: "absent"}); err == nil {
		t.Error("CosignHead of a log that does not exist was answered")
	}
}

func TestNewHTTPCosigner_RefusesTheURL(t *testing.T) {
	for _, c := range []struct{ url, token string }{
		{"https://user:hunter2@w.example.com", ""},
		{"https://user:hunter2@w.example.com:port", ""},
		{"https://w.example.com/?hunter2", ""},
		{"https://w.example.com/#hunter2", ""},
		{"ftp://w.example.com", ""},
		{"w.example.com", ""},
		{"https:///vlog", ""},
		{"http://w.example.com", "hunter2"},
		{"http://localhost:8080", "hunter2"},
	} {
		_, err := sdk.NewHTTPCosigner(sdk.HTTPCosignerConfig{URL: c.url, Token: c.token})
		var refused *sdk.HTTPCosignerURLError
		if !errors.As(err, &refused) {
			t.Errorf("NewHTTPCosigner(%q) = %v, want *HTTPCosignerURLError", c.url, err)
		} else if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("NewHTTPCosigner(%q): the error holds the secret: %v", c.url, err)
		}
	}
	for _, c := range []struct{ url, token string }{
		{"http://w.example.com", ""},
		{"http://127.0.0.1:8080", "hunter2"},
		{"http://[::1]:8080/vlog/", "hunter2"},
	} {
		if _, err := sdk.NewHTTPCosigner(sdk.HTTPCosignerConfig{URL: c.url, Token: c.token}); err != nil {
			t.Errorf("NewHTTPCosigner(%q): %v", c.url, err)
		}
	}
}

func TestHTTPCosigner_AnswersThatAreNoSignature(t *testing.T) {
	var elsewhere bool
	mux := http.NewServeMux()
	mux.HandleFunc("/elsewhere", func(http.ResponseWriter, *http.Request) { elsewhere = true })
	mux.Handle("/moved/add-checkpoint", http.RedirectHandler("/elsewhere", http.StatusTemporaryRedirect))
	mux.HandleFunc("/long/add-checkpoint", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("a"), 1<<20))
	})
	mux.HandleFunc("/forbidden/add-checkpoint", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no \x1b[31mkey", http.StatusForbidden)
	})
	for name, body := range map[string]string{"signed": "+3\n", "padded": "03\n", "unended": "3", "words": "three\n"} {
		mux.HandleFunc("/"+name+"/add-checkpoint", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/x.tlog.size")
			w.WriteHeader(http.StatusConflict)
			_, _ = io.WriteString(w, body)
		})
	}
	mux.HandleFunc("/untyped/add-checkpoint", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, "3\n")
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	for path, status := range map[string]int{
		"moved": 307, "long": 200, "forbidden": 403,
		"signed": 409, "padded": 409, "unended": 409, "words": 409, "untyped": 409,
	} {
		c, err := sdk.NewHTTPCosigner(sdk.HTTPCosignerConfig{URL: server.URL + "/" + path})
		if err != nil {
			t.Fatalf("NewHTTPCosigner: %v", err)
		}
		_, err = c.VlogCosign(context.Background(), &vlogwire.CosignRequest{Checkpoint: []byte("note")})
		var answer *sdk.VlogCosignerAnswerError
		if !errors.As(err, &answer) || answer.Status != status {
			t.Errorf("%s: err = %v, want *VlogCosignerAnswerError with status %d", path, err, status)
		} else if len(err.Error()) > 1000 || strings.ContainsRune(err.Error(), '\x1b') {
			t.Errorf("%s: the error carries the answer unbounded or unquoted", path)
		}
		var invalid *vlog.InvalidCosignRequestError
		if _, err := c.VlogCosign(context.Background(), &vlogwire.CosignRequest{Consistency: make([][]byte, vlog.MaxConsistencyProof+1)}); !errors.As(err, &invalid) {
			t.Errorf("%s: a proof of too many hashes = %v, want *vlog.InvalidCosignRequestError", path, err)
		}
	}
	if elsewhere {
		t.Error("the redirect was followed")
	}
}
