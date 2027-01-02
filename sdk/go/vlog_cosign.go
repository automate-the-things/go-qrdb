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

package sdk

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

const (
	// DefaultCosignTimeout is how long CosignHead waits for one co-signer
	// when the request sets no timeout.
	DefaultCosignTimeout = 30 * time.Second

	// maxCosignAsks bounds how often CosignHead asks one co-signer: from
	// size 0, from the size it answers, and once more when another caller
	// moved it on in between.
	maxCosignAsks = 3

	// maxCosignAnswer bounds the answer of an HTTP co-signer. Sixteen
	// ML-DSA-44 signature lines fit.
	maxCosignAnswer = 64 << 10

	// maxCosignExcerpt bounds how much of a refusal's text an error quotes.
	maxCosignExcerpt = 200
)

// VlogCosigner cosigns checkpoints of a log it watches. A node's client
// (Client.Vlog) is one, and HTTPCosigner is one for any C2SP witness.
// VlogCosign returns when ctx ends, and refuses a request that names another
// size than the last one cosigned with *vlog.StaleCheckpointError.
type VlogCosigner interface {
	VlogCosign(ctx context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error)
}

// VlogCosignTarget is one co-signer CosignHead asks. Name is what its answer
// is reported under: an address, for example.
type VlogCosignTarget struct {
	Name     string
	Cosigner VlogCosigner
}

// CosignHeadRequest names the log and the co-signers to ask.
type CosignHeadRequest struct {
	Log       string
	Cosigners []VlogCosignTarget

	// Timeout is how long each co-signer has to answer, the proofs it asks
	// for included; zero is DefaultCosignTimeout.
	Timeout time.Duration
}

// CosignAnswer is what one co-signer answered. Stored names the keys whose
// lines the log stored. Err is why a line is missing: the co-signer did not
// answer or refused, or the log refused a line (*VlogLineRefusedError).
type CosignAnswer struct {
	Name   string
	Stored []string
	Err    error
}

// CosignHeadResult is what CosignHead did: the checkpoint it sent, an answer
// for each co-signer in the order of the request, and the log's report on the
// checkpoint afterwards.
type CosignHeadResult struct {
	Checkpoint []byte
	Size       uint64
	Answers    []CosignAnswer
	Report     vlogwire.CosignReport
}

// VlogNoCheckpointError reports a log with no signed checkpoint, so there is
// nothing to cosign. VlogSignHead signs one.
type VlogNoCheckpointError struct{ Log string }

func (e *VlogNoCheckpointError) Error() string {
	return "log " + strconv.Quote(e.Log) + " has no signed checkpoint to cosign"
}

// VlogNoCosignersError reports a log created without co-signers, which
// refuses every signature line but its own.
type VlogNoCosignersError struct{ Log string }

func (e *VlogNoCosignersError) Error() string {
	return "log " + strconv.Quote(e.Log) + " has no co-signers"
}

// VlogLineRefusedError reports a co-signer's signature line the log did not
// store.
type VlogLineRefusedError struct {
	Key string
	Err error
}

func (e *VlogLineRefusedError) Error() string {
	return "the log did not store the line of " + strconv.Quote(e.Key) + ": " + e.Err.Error()
}

func (e *VlogLineRefusedError) Unwrap() error { return e.Err }

// VlogCosignerAnswerError reports an answer of a co-signer that holds no
// usable signature line. Status is the HTTP status of the answer, 0 when it
// did not come over HTTP.
type VlogCosignerAnswerError struct {
	Status int
	Reason string
}

func (e *VlogCosignerAnswerError) Error() string {
	if e.Status == 0 {
		return "co-signer answer: " + e.Reason
	}
	return "co-signer answered HTTP " + strconv.Itoa(e.Status) + ": " + e.Reason
}

// CosignHead sends the latest checkpoint of a log to each co-signer and hands
// the signature lines they return in to the log. It signs no checkpoint
// itself. The co-signers are asked at once, each under its own timeout; one
// that is down or refuses is reported in its answer and stops no other. The
// caller reads from the result's report whether the threshold is met.
func CosignHead(ctx context.Context, log transport.VlogClient, req CosignHeadRequest) (*CosignHeadResult, error) {
	head, err := log.VlogHead(ctx, &vlogwire.HeadRequest{Log: req.Log})
	if err != nil {
		return nil, err
	}
	if len(head.Checkpoint) == 0 {
		return nil, &VlogNoCheckpointError{Log: req.Log}
	}
	if head.Report == nil {
		return nil, &VlogNoCosignersError{Log: req.Log}
	}
	checkpoint, err := vlog.ParseCheckpoint(head.Checkpoint)
	if err != nil {
		return nil, err
	}
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = DefaultCosignTimeout
	}

	round := cosignRound{log: log, name: req.Log, checkpoint: checkpoint}
	round.note = round.withLines(logLines(head.Checkpoint, checkpoint, head.Report))
	type reply struct {
		index int
		lines []byte
		err   error
	}
	replies := make(chan reply, len(req.Cosigners))
	for i, target := range req.Cosigners {
		go func() {
			askCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			lines, err := round.ask(askCtx, target.Cosigner)
			replies <- reply{index: i, lines: lines, err: err}
		}()
	}

	result := &CosignHeadResult{
		Checkpoint: round.note,
		Size:       checkpoint.Size,
		Answers:    make([]CosignAnswer, len(req.Cosigners)),
		Report:     *head.Report,
	}
	for range req.Cosigners {
		r := <-replies
		answer := CosignAnswer{Name: req.Cosigners[r.index].Name, Err: r.err}
		if r.err == nil {
			answer.Stored, answer.Err = round.handIn(ctx, r.lines, &result.Report)
		}
		result.Answers[r.index] = answer
	}
	return result, nil
}

// logLines returns the signature lines of note without those of the co-signers
// report names. A co-signer may refuse a checkpoint that carries its own line,
// so one that was asked before could not be asked again at the same size. The
// first line is the log's, whatever its key is named.
func logLines(note []byte, checkpoint *vlog.Checkpoint, report *vlogwire.CosignReport) []byte {
	var own []byte
	i := 0
	for line := range bytes.Lines(note[len(checkpoint.Text)+1:]) {
		key := checkpoint.Signatures[i].KeyName
		if i == 0 || !slices.ContainsFunc(report.Cosignatures, func(c vlogwire.Cosignature) bool { return c.Cosigner == key }) {
			own = append(own, line...)
		}
		i++
	}
	return own
}

// cosignRound is one checkpoint on its way to the co-signers and back.
type cosignRound struct {
	log        transport.VlogClient
	name       string
	note       []byte
	checkpoint *vlog.Checkpoint
}

// ask returns the signature lines of cosigner. It asks from size 0, and again
// with a proof from the size the co-signer names as its last.
func (r *cosignRound) ask(ctx context.Context, cosigner VlogCosigner) ([]byte, error) {
	req := &vlogwire.CosignRequest{Checkpoint: r.note}
	for asked := 1; ; asked++ {
		res, err := cosigner.VlogCosign(ctx, req)
		if err == nil {
			return res.Signatures, nil
		}
		var stale *vlog.StaleCheckpointError
		if !errors.As(err, &stale) || asked == maxCosignAsks || stale.Size == req.OldSize || stale.Size > r.checkpoint.Size {
			return nil, err
		}
		req = &vlogwire.CosignRequest{Checkpoint: r.note, OldSize: stale.Size}
		if stale.Size == 0 || stale.Size == r.checkpoint.Size {
			continue
		}
		proof, err := r.log.VlogProveConsistency(ctx, &vlogwire.ConsistencyRequest{Log: r.name, Size1: stale.Size, Size2: r.checkpoint.Size})
		if err != nil {
			return nil, fmt.Errorf("consistency proof from size %d: %w", stale.Size, err)
		}
		req.Consistency = proof.Hashes
	}
}

// handIn stores lines, a co-signer's answer, each on its own, since one line
// the log refuses refuses the whole note. It returns the keys whose lines are
// stored and sets report to the log's newest. A witness may sign with keys the
// log does not list, so such a line is an error only when no line is stored.
func (r *cosignRound) handIn(ctx context.Context, lines []byte, report *vlogwire.CosignReport) ([]string, error) {
	signed, err := vlog.ParseCheckpoint(r.withLines(lines))
	if err != nil {
		return nil, &VlogCosignerAnswerError{Reason: err.Error()}
	}
	if !bytes.Equal(signed.Text, r.checkpoint.Text) {
		return nil, &VlogCosignerAnswerError{Reason: "more than signature lines"}
	}

	var stored []string
	var refused, unknown []error
	i := 0
	for line := range bytes.Lines(lines) {
		key := signed.Signatures[i].KeyName
		i++
		res, err := r.log.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: r.name, Checkpoint: r.withLines(line)})
		if err == nil {
			stored = append(stored, key)
			*report = res.Report
			continue
		}
		err = &VlogLineRefusedError{Key: key, Err: err}
		var notListed *vlog.UnknownCosignerError
		if errors.As(err, &notListed) {
			unknown = append(unknown, err)
		} else {
			refused = append(refused, err)
		}
	}
	if len(stored) == 0 {
		refused = append(refused, unknown...)
	}
	return stored, errors.Join(refused...)
}

// withLines returns the checkpoint's text as a note with lines.
func (r *cosignRound) withLines(lines []byte) []byte {
	return bytes.Join([][]byte{r.checkpoint.Text, lines}, []byte("\n"))
}

// HTTPCosignerConfig says how to reach a co-signer over HTTP.
type HTTPCosignerConfig struct {
	// URL is the co-signer's submission prefix, without "/add-checkpoint".
	// A node's is https://HOST:PORT/vlog.
	URL string

	// Token, when set, is sent as "Authorization: Bearer". It is sent over
	// TLS or to a loopback IP address only.
	Token string

	// TLS is the client's configuration: the trusted roots, or a client
	// certificate. Nil trusts the system's roots.
	TLS *tls.Config
}

// HTTPCosignerURLError reports a co-signer URL NewHTTPCosigner refuses. Host is
// empty when the URL has none.
type HTTPCosignerURLError struct {
	Host   string
	Reason string
}

func (e *HTTPCosignerURLError) Error() string {
	if e.Host == "" {
		return "co-signer URL: " + e.Reason
	}
	return "co-signer URL of " + strconv.Quote(e.Host) + ": " + e.Reason
}

// HTTPCosigner is a client of a co-signer that serves the C2SP tlog-witness
// add-checkpoint call, as a node does under /vlog. It follows no redirect and
// reads a bounded answer. It is safe for concurrent use.
type HTTPCosigner struct {
	endpoint string
	token    string
	client   *http.Client
}

// NewHTTPCosigner returns the client of the co-signer cfg names.
func NewHTTPCosigner(cfg HTTPCosignerConfig) (*HTTPCosigner, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		// The parse error quotes the URL, which may hold a password.
		return nil, &HTTPCosignerURLError{Reason: "not a URL"}
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" {
		return nil, &HTTPCosignerURLError{Host: u.Host, Reason: "want https://HOST[:PORT][/PATH]"}
	}
	if u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, &HTTPCosignerURLError{Host: u.Host, Reason: "a user, query or fragment is not allowed"}
	}
	if cfg.Token != "" && u.Scheme != "https" && !net.ParseIP(u.Hostname()).IsLoopback() {
		return nil, &HTTPCosignerURLError{Host: u.Host, Reason: "a token is sent over https or to a loopback IP address only"}
	}
	tlsConfig, err := transport.BuildTLSConfig(transport.TLSBuildOptions{Custom: cfg.TLS, Enabled: true})
	if err != nil {
		return nil, err
	}
	return &HTTPCosigner{
		endpoint: u.JoinPath("add-checkpoint").String(),
		token:    cfg.Token,
		client: &http.Client{
			Transport: &http.Transport{
				Proxy:             http.ProxyFromEnvironment,
				TLSClientConfig:   tlsConfig,
				ForceAttemptHTTP2: true,
				IdleConnTimeout:   DefaultCosignTimeout,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

// VlogCosign sends the checkpoint with add-checkpoint. A 409 that names the
// last cosigned size is *vlog.StaleCheckpointError; every other refusal is
// *VlogCosignerAnswerError.
func (c *HTTPCosigner) VlogCosign(ctx context.Context, req *vlogwire.CosignRequest) (*vlogwire.CosignResult, error) {
	body, err := addCheckpointBody(req)
	if err != nil {
		return nil, err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if c.token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	answer, err := io.ReadAll(io.LimitReader(resp.Body, maxCosignAnswer+1))
	if err != nil {
		return nil, err
	}
	if len(answer) > maxCosignAnswer {
		return nil, &VlogCosignerAnswerError{Status: resp.StatusCode, Reason: "more than " + strconv.Itoa(maxCosignAnswer) + " bytes"}
	}
	if resp.StatusCode == http.StatusOK {
		return &vlogwire.CosignResult{Signatures: answer}, nil
	}
	if size, ok := staleSize(resp, answer); ok {
		return nil, &vlog.StaleCheckpointError{Size: size}
	}
	if len(answer) > maxCosignExcerpt {
		answer = answer[:maxCosignExcerpt]
	}
	return nil, &VlogCosignerAnswerError{Status: resp.StatusCode, Reason: strconv.Quote(strings.TrimSpace(string(answer)))}
}

// addCheckpointBody renders req as the body of add-checkpoint: the old size,
// the proof, an empty line and the checkpoint.
func addCheckpointBody(req *vlogwire.CosignRequest) ([]byte, error) {
	if len(req.Consistency) > vlog.MaxConsistencyProof {
		return nil, &vlog.InvalidCosignRequestError{Reason: strconv.Itoa(len(req.Consistency)) + " proof hashes, want at most " + strconv.Itoa(vlog.MaxConsistencyProof)}
	}
	var b bytes.Buffer
	b.WriteString("old " + strconv.FormatUint(req.OldSize, 10) + "\n")
	for _, hash := range req.Consistency {
		b.WriteString(base64.StdEncoding.EncodeToString(hash) + "\n")
	}
	b.WriteByte('\n')
	b.Write(req.Checkpoint)
	return b.Bytes(), nil
}

// staleSize returns the size a 409 answer names as the last one cosigned:
// a decimal without leading zeros and a newline.
func staleSize(resp *http.Response, answer []byte) (uint64, bool) {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusConflict || err != nil || mediaType != "text/x.tlog.size" {
		return 0, false
	}
	size, err := strconv.ParseUint(strings.TrimSuffix(string(answer), "\n"), 10, 64)
	if err != nil || strconv.FormatUint(size, 10)+"\n" != string(answer) {
		return 0, false
	}
	return size, true
}
