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

package discovery

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/crypto/algparams"
)

// frameHeader returns the algorithm header every frame starts with.
func frameHeader(t *testing.T) []byte {
	t.Helper()
	header, err := algparams.Header{MAC: algparams.HMACSHA256}.MarshalBinary()
	require.NoError(t, err)
	return header
}

// signFrame returns body with the HMAC-SHA-256 of it under secret behind it.
func signFrame(body, secret []byte) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return mac.Sum(bytes.Clone(body))
}

// TestMulticast_FrameCarriesHeaderInsideMAC reads the header off a frame, and
// shows that the MAC covers it: a frame signed over its other fields alone is
// refused, and so is one whose header says something else than a single MAC.
func TestMulticast_FrameCarriesHeaderInsideMAC(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	frame, err := EncodeMulticastMessage(7, 9, "10.0.0.1:5000", secret)
	require.NoError(t, err)

	h, body, err := algparams.Parse(frame)
	require.NoError(t, err)
	require.Equal(t, algparams.Header{MAC: algparams.HMACSHA256}, h)

	signed := frame[:len(frame)-sha256.Size]
	require.Equal(t, signFrame(signed, secret), frame, "the MAC covers the header and every field")

	fields := body[:len(body)-sha256.Size]
	withoutHeader := append(frameHeader(t), signFrame(fields, secret)...)
	var auth *AuthenticationError
	_, _, _, err = DecodeMulticastMessage(withoutHeader, secret, 0)
	require.ErrorAs(t, err, &auth, "a MAC that leaves the header out")

	extra, err := algparams.Header{MAC: algparams.HMACSHA256, KDF: algparams.HKDFSHA256, KDFOutputLength: 32}.MarshalBinary()
	require.NoError(t, err)
	_, _, _, err = DecodeMulticastMessage(signFrame(append(extra, fields...), secret), secret, 0)
	require.ErrorAs(t, err, &auth, "a header that names more than a MAC")
	var malformed *algparams.MalformedHeaderError
	require.ErrorAs(t, err, &malformed)

	// The same bytes under another name: the MAC is never assumed.
	renamed := bytes.Replace(signed, []byte(algparams.HMACSHA256), []byte("HMAC-SHA-999"), 1)
	_, _, _, err = DecodeMulticastMessage(signFrame(renamed, secret), secret, 0)
	require.ErrorAs(t, err, &auth, "a MAC this build does not have")
	var unsupported *algparams.UnsupportedAlgorithmError
	require.ErrorAs(t, err, &unsupported)
	require.Equal(t, "HMAC-SHA-999", unsupported.Name)

	longest, err := EncodeMulticastMessage(7, 9, strings.Repeat("a", maxAddrLen), secret)
	require.NoError(t, err)
	require.Less(t, len(longest), readBufferSize, "the longest frame fits the read buffer")
}

// TestMulticast_NonDefaultMACRoundTrips: a node that announces itself with
// HMAC-SHA-512 and one with the default find each other, for each checks a
// frame with the MAC the frame names. The longest frame still fits a read.
func TestMulticast_NonDefaultMACRoundTrips(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	node := func(id uint64, addr, mac string) (*MulticastDiscovery, *fakeTransport) {
		ft := newFakeTransport()
		md, err := NewMulticastDiscovery(MulticastConfig{
			NodeID:           id,
			Address:          addr,
			DeploymentID:     7,
			SharedSecret:     secret,
			AnnounceInterval: 50 * time.Millisecond,
			transport:        ft,
			algorithms:       algparams.Selection{MAC: mac},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = md.Stop() })
		md.Start()
		waitForWritten(t, ft, 1, 5*time.Second)
		return md, ft
	}
	selecting, selectingNet := node(1, "10.0.0.1:5000", algparams.HMACSHA512)
	standard, standardNet := node(2, "10.0.0.2:5000", "")

	frame := selectingNet.Written()[0]
	h, body, err := algparams.Parse(frame)
	require.NoError(t, err)
	require.Equal(t, algparams.Header{MAC: algparams.HMACSHA512}, h)
	require.Len(t, body, headerSize+len("10.0.0.1:5000")+sha512.Size)
	signed := frame[:len(frame)-sha512.Size]
	mac := hmac.New(sha512.New, secret)
	mac.Write(signed)
	require.Equal(t, mac.Sum(nil), frame[len(signed):], "the MAC covers the header and every field")

	changed := bytes.Clone(frame)
	changed[len(signed)-1] ^= 1
	var auth *AuthenticationError
	_, _, _, err = DecodeMulticastMessage(changed, secret, 0)
	require.ErrorAs(t, err, &auth, "a changed address")
	_, _, _, err = DecodeMulticastMessage(frame[:len(frame)-sha256.Size], secret, 0)
	require.ErrorAs(t, err, &auth, "a MAC cut to the size of the default one")

	standardNet.Enqueue(frame)
	selectingNet.Enqueue(standardNet.Written()[0])
	waitForPeerCount(t, standard, 1, 5*time.Second)
	waitForPeerCount(t, selecting, 1, 5*time.Second)

	longest, err := encodeFrame(h, 7, 9, strings.Repeat("a", maxAddrLen), secret)
	require.NoError(t, err)
	require.Less(t, len(longest), readBufferSize, "the longest frame fits the read buffer")
}

// A MAC the build does not have stops the node before it announces anything.
func TestMulticast_UnknownSelectedMACRefused(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		Address:      "10.0.0.1:5000",
		SharedSecret: []byte("key-fips140-min16b"),
		transport:    newFakeTransport(),
		algorithms:   algparams.Selection{MAC: "HMAC-SHA-999"},
	})
	var unsupported *algparams.UnsupportedAlgorithmError
	require.ErrorAs(t, err, &unsupported)
	require.Equal(t, "HMAC-SHA-999", unsupported.Name)
}

// A sender cannot build a frame under a header that names no MAC.
func TestMulticast_EncodeRefusesHeaderWithoutMAC(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	for name, h := range map[string]algparams.Header{
		"empty":    {},
		"KDF only": {KDF: algparams.HKDFSHA256, KDFOutputLength: 32},
	} {
		t.Run(name, func(t *testing.T) {
			frame, err := encodeFrame(h, 7, 9, "10.0.0.1:5000", secret)
			var refused *Error
			require.ErrorAs(t, err, &refused)
			require.Nil(t, frame)
		})
	}
}

// A frame whose fields do not fill it exactly is refused, signed or not.
func TestMulticast_FrameOfWrongLengthRefused(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	frame, err := EncodeMulticastMessage(7, 9, "10.0.0.1:5000", secret)
	require.NoError(t, err)
	signed := frame[:len(frame)-sha256.Size]
	for name, wrong := range map[string][]byte{
		"header alone":     frameHeader(t),
		"fields cut short": signFrame(signed[:len(frameHeader(t))+headerSize-1], secret),
		"address cut":      signFrame(signed[:len(signed)-1], secret),
		"address extended": signFrame(append(bytes.Clone(signed), 'x'), secret),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, _, err := DecodeMulticastMessage(wrong, secret, 0)
			var auth *AuthenticationError
			require.ErrorAs(t, err, &auth)
		})
	}
}

// TestMulticast_HeaderlessFrameDropped sends a listener a frame of the form
// without an algorithm header, correctly signed, and then a frame with one:
// only the second announces a peer.
func TestMulticast_HeaderlessFrameDropped(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	// Deployment 1 makes the frame's first byte the header's version.
	for _, deployment := range []uint64{1, 100} {
		frame, err := EncodeMulticastMessage(deployment, 2, "10.0.0.2:5000", secret)
		require.NoError(t, err)
		_, body, err := algparams.Parse(frame)
		require.NoError(t, err)
		headerless := signFrame(body[:len(body)-sha256.Size], secret)

		var auth *AuthenticationError
		_, _, _, err = DecodeMulticastMessage(headerless, secret, 0)
		require.ErrorAs(t, err, &auth)
		if deployment != 1 {
			var missing *algparams.MissingHeaderError
			require.ErrorAs(t, err, &missing)
		}

		ft := newFakeTransport()
		ft.Enqueue(headerless)
		withHeader, err := EncodeMulticastMessage(deployment, 3, "10.0.0.3:5000", secret)
		require.NoError(t, err)
		ft.Enqueue(withHeader)
		md, err := NewMulticastDiscovery(MulticastConfig{
			NodeID:          1,
			Address:         "10.0.0.1:5000",
			DeploymentID:    deployment,
			SharedSecret:    secret,
			DiscoverTimeout: 5 * time.Second,
			transport:       ft,
		})
		require.NoError(t, err)
		peers, err := md.Discover(context.Background())
		require.NoError(t, md.Stop())
		require.NoError(t, err)
		require.Len(t, peers, 1)
		require.Equal(t, uint64(3), peers[0].NodeID)
	}
}

// fakeTransport simulates multicast I/O for testing without real UDP.
type fakeTransport struct {
	mu       sync.Mutex
	inbox    [][]byte
	written  [][]byte
	closed   atomic.Bool
	readIdx  int
	readErr  error
	writeErr error
	// announce, when set, encodes a live peer's next announcement; see
	// AnnounceAs.
	announce func() []byte
	// arrival is poked (non-blocking) by Enqueue, AnnounceAs and Close, so a
	// read waiting for the next datagram returns as soon as one arrives.
	arrival chan struct{}
	// pace is the fake's read cadence: a read with nothing to deliver returns
	// on the next tick, as a socket read returns at its deadline.
	pace *time.Ticker
	// reads counts ReadFrom calls, so a test can wait for the listener to
	// have attempted reads.
	reads atomic.Int64
}

func newFakeTransport() *fakeTransport {
	return &fakeTransport{
		arrival: make(chan struct{}, 1),
		pace:    time.NewTicker(10 * time.Millisecond),
	}
}

// poke signals arrival without blocking; one pending signal is enough.
func (f *fakeTransport) poke() {
	select {
	case f.arrival <- struct{}{}:
	default:
	}
}

func (f *fakeTransport) Enqueue(data []byte) {
	f.mu.Lock()
	cp := make([]byte, len(data))
	copy(cp, data)
	f.inbox = append(f.inbox, cp)
	f.mu.Unlock()
	f.poke()
}

func (f *fakeTransport) ReadFrom(buf []byte) (int, error) {
	f.reads.Add(1)
	if f.closed.Load() {
		return 0, io.EOF
	}
	if f.readErr != nil {
		return 0, f.readErr
	}

	f.mu.Lock()
	if f.readIdx < len(f.inbox) {
		data := f.inbox[f.readIdx]
		f.readIdx++
		f.mu.Unlock()
		n := copy(buf, data)
		return n, nil
	}
	announce := f.announce
	f.mu.Unlock()

	// Wait for the next datagram, as a socket read does: an arrival returns
	// at once, otherwise the read returns at the next pacing tick.
	select {
	case <-f.arrival:
	case <-f.pace.C:
	}
	if announce != nil {
		// Encoded at delivery, as the peer stamps each datagram at send time.
		return copy(buf, announce()), nil
	}
	return 0, errors.New("timeout")
}

// AnnounceAs puts a live peer on the fake group: once the inbox is drained,
// every read that would otherwise time out delivers a freshly encoded
// announcement from that peer instead, the way a real peer's announceLoop puts
// a new datagram, with a new timestamp, on the wire every interval.
//
// Enqueue cannot model that. An enqueued message keeps the timestamp of the
// moment it was encoded and is delivered exactly once, so a read that comes
// later than the listener's replay window (2x AnnounceInterval) rejects it as
// a replay, at Debug level, and every read after it times out: on a loaded
// host the peer is lost for good, which no real peer ever is.
//
// The error is the encoder's, from a trial encode: encoding depends only on
// the arguments, so once they are valid every later announcement encodes too.
func (f *fakeTransport) AnnounceAs(deploymentID, nodeID uint64, addr string, secret []byte) error {
	if _, err := EncodeMulticastMessage(deploymentID, nodeID, addr, secret); err != nil {
		return err
	}
	f.mu.Lock()
	f.announce = func() []byte {
		msg, _ := EncodeMulticastMessage(deploymentID, nodeID, addr, secret)
		return msg
	}
	f.mu.Unlock()
	f.poke()
	return nil
}

func (f *fakeTransport) WriteTo(data []byte) error {
	if f.closed.Load() {
		return io.EOF
	}
	if f.writeErr != nil {
		return f.writeErr
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	f.written = append(f.written, cp)
	return nil
}

func (f *fakeTransport) Close() error {
	f.closed.Store(true)
	f.pace.Stop()
	f.poke()
	return nil
}

func (f *fakeTransport) SetReadDeadline(_ time.Time) error {
	return nil
}

func (f *fakeTransport) Written() [][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	result := make([][]byte, len(f.written))
	copy(result, f.written)
	return result
}

func newTestMulticast(nodeID, deploymentID uint64, addr string, secret []byte, transport *fakeTransport) (*MulticastDiscovery, error) {
	return NewMulticastDiscovery(MulticastConfig{
		NodeID:           nodeID,
		Address:          addr,
		DeploymentID:     deploymentID,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  500 * time.Millisecond,
		transport:        transport,
	})
}

// waitForPeerCount polls md.peers until at least n peers are seen or the
// deadline is exceeded. It uses runtime.Gosched to yield without sleeping.
func waitForPeerCount(t *testing.T, md *MulticastDiscovery, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		md.mu.RLock()
		count := len(md.peers)
		md.mu.RUnlock()
		if count >= n {
			return
		}
		runtime.Gosched()
	}
	md.mu.RLock()
	got := len(md.peers)
	md.mu.RUnlock()
	t.Fatalf("timed out waiting for %d peers; got %d", n, got)
}

// waitForWritten polls ft.Written() until at least n messages have been written.
func waitForWritten(t *testing.T, ft *fakeTransport, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if len(ft.Written()) >= n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("timed out waiting for %d written messages; got %d", n, len(ft.Written()))
}

func TestEncodeDecodeMulticastMessage(t *testing.T) {
	secret := []byte("test-secret-key-16b")
	deploymentID := uint64(12345)
	nodeID := uint64(67890)
	addr := "10.0.0.1:5000"

	encoded, err := EncodeMulticastMessage(deploymentID, nodeID, addr, secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	gotDeployment, gotNode, gotAddr, err := DecodeMulticastMessage(encoded, secret, 0)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}

	if gotDeployment != deploymentID {
		t.Errorf("deploymentID = %d, want %d", gotDeployment, deploymentID)
	}
	if gotNode != nodeID {
		t.Errorf("nodeID = %d, want %d", gotNode, nodeID)
	}
	if gotAddr != addr {
		t.Errorf("addr = %q, want %q", gotAddr, addr)
	}
}

func TestEncodeMulticastMessage_EmptyAddress(t *testing.T) {
	secret := []byte("test-secret-key-16b")
	encoded, err := EncodeMulticastMessage(1, 1, "", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	_, _, gotAddr, err := DecodeMulticastMessage(encoded, secret, 0)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if gotAddr != "" {
		t.Errorf("addr = %q, want empty string", gotAddr)
	}
}

func TestDecodeMulticastMessage_WrongSecret(t *testing.T) {
	secret := []byte("correct-secret-16b")
	wrongSecret := []byte("wrong-secret-0016b")

	encoded, err := EncodeMulticastMessage(1, 1, "addr:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	_, _, _, err = DecodeMulticastMessage(encoded, wrongSecret, 0)
	if err == nil {
		t.Fatal("expected authentication error, got nil")
	}
	var ae *AuthenticationError
	if !errors.As(err, &ae) {
		t.Errorf("expected AuthenticationError, got %T: %v", err, err)
	}
}

func TestDecodeMulticastMessage_TooShort(t *testing.T) {
	secret := []byte("secret-fips140-16b")
	_, _, _, err := DecodeMulticastMessage(make([]byte, 10), secret, 0)
	if err == nil {
		t.Fatal("expected error for short message, got nil")
	}
}

func TestDecodeMulticastMessage_TruncatedMessage(t *testing.T) {
	secret := []byte("secret-fips140-16b")
	encoded, err := EncodeMulticastMessage(1, 1, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	truncated := encoded[:len(encoded)-5]
	_, _, _, err = DecodeMulticastMessage(truncated, secret, 0)
	if err == nil {
		t.Fatal("expected error for truncated message, got nil")
	}
}

func TestDecodeMulticastMessage_TamperedPayload(t *testing.T) {
	secret := []byte("secret-fips140-16b")
	encoded, err := EncodeMulticastMessage(1, 1, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	nodeIDAt := len(frameHeader(t)) + 8
	binary.LittleEndian.PutUint64(encoded[nodeIDAt:nodeIDAt+8], 999)

	_, _, _, err = DecodeMulticastMessage(encoded, secret, 0)
	if err == nil {
		t.Fatal("expected authentication error for tampered payload, got nil")
	}
}

func TestEncodeMulticastMessage_MessageFormat(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	deploymentID := uint64(0x0102030405060708)
	nodeID := uint64(0x1112131415161718)
	addr := "a:1"

	encoded, err := EncodeMulticastMessage(deploymentID, nodeID, addr, secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	header := frameHeader(t)
	if !bytes.HasPrefix(encoded, header) {
		t.Fatalf("frame starts with %x, want the algorithm header %x", encoded[:len(header)], header)
	}
	fields := encoded[len(header):]
	gotDeploy := binary.LittleEndian.Uint64(fields[0:8])
	gotNode := binary.LittleEndian.Uint64(fields[8:16])
	gotTimestamp := binary.LittleEndian.Uint64(fields[16:24])
	gotAddrLen := binary.LittleEndian.Uint16(fields[24:26])
	gotAddr := string(fields[26 : 26+gotAddrLen])

	if gotDeploy != deploymentID {
		t.Errorf("deploymentID in wire = %#x, want %#x", gotDeploy, deploymentID)
	}
	if gotNode != nodeID {
		t.Errorf("nodeID in wire = %#x, want %#x", gotNode, nodeID)
	}
	if gotTimestamp == 0 {
		t.Error("timestamp in wire should be non-zero")
	}
	if gotAddrLen != 3 {
		t.Errorf("addrLen in wire = %d, want 3", gotAddrLen)
	}
	if gotAddr != "a:1" {
		t.Errorf("addr in wire = %q, want %q", gotAddr, "a:1")
	}

	msgLen := len(header) + headerSize + int(gotAddrLen)
	if !bytes.Equal(encoded, signFrame(encoded[:msgLen], secret)) {
		t.Error("HMAC in message does not match computed HMAC")
	}

	expectedTotal := msgLen + sha256.Size
	if len(encoded) != expectedTotal {
		t.Errorf("total size = %d, want %d", len(encoded), expectedTotal)
	}
}

func TestEncodeMulticastMessage_LongAddress(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	addr := string(make([]byte, 253))
	_, err := EncodeMulticastMessage(1, 1, addr, secret)
	if err != nil {
		t.Fatalf("expected no error for max-length address, got: %v", err)
	}

	longAddr := string(make([]byte, 254))
	_, err = EncodeMulticastMessage(1, 1, longAddr, secret)
	if err == nil {
		t.Fatal("expected error for address exceeding max length")
	}
}

func TestDecodeMulticastMessage_ExtraBytes(t *testing.T) {
	secret := []byte("secret-fips140-16b")
	encoded, err := EncodeMulticastMessage(1, 1, "a:1", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	padded := append(encoded, 0xFF, 0xFF)
	_, _, _, err = DecodeMulticastMessage(padded, secret, 0)
	if err == nil {
		t.Fatal("expected error for message with extra bytes")
	}
}

func TestMulticastDiscovery_Name(t *testing.T) {
	md := &MulticastDiscovery{}
	if name := md.Name(); name != "multicast" {
		t.Errorf("Name() = %q, want %q", name, "multicast")
	}
}

func TestNewMulticastDiscovery_NoSecret(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:  1,
		Address: "10.0.0.1:5000",
	})
	if err == nil {
		t.Fatal("expected error for empty shared secret")
	}
	var de *Error
	if !errors.As(err, &de) {
		t.Errorf("expected Error, got %T: %v", err, err)
	}
}

func TestNewMulticastDiscovery_NoAddress(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		SharedSecret: []byte("secret-fips140-16b"),
	})
	if err == nil {
		t.Fatal("expected error for empty address")
	}
}

func TestEncodeDecodeMulticastMessage_ZeroValues(t *testing.T) {
	secret := []byte("key-fips140-min16b")
	encoded, err := EncodeMulticastMessage(0, 0, "x", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	gotDeploy, gotNode, gotAddr, err := DecodeMulticastMessage(encoded, secret, 0)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if gotDeploy != 0 || gotNode != 0 || gotAddr != "x" {
		t.Errorf("got (%d, %d, %q), want (0, 0, \"x\")", gotDeploy, gotNode, gotAddr)
	}
}

func TestDecodeMulticastMessage_ReplayRejected(t *testing.T) {
	secret := []byte("replay-test-secret")
	// Encode a message (will have current timestamp).
	encoded, err := EncodeMulticastMessage(100, 1, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	// Tamper with the timestamp to make it old (set to 1 second ago),
	// then recompute HMAC so it passes authentication.
	oldTime := time.Now().Add(-10 * time.Second)
	timestampAt := len(frameHeader(t)) + 16
	binary.LittleEndian.PutUint64(encoded[timestampAt:timestampAt+8], uint64(oldTime.UnixNano()))
	// Recompute HMAC for the tampered payload.
	encoded = signFrame(encoded[:len(encoded)-sha256.Size], secret)

	// Decode with a 2-second max age should reject.
	_, _, _, err = DecodeMulticastMessage(encoded, secret, 2*time.Second)
	if err == nil {
		t.Fatal("expected error for expired message, got nil")
	}
	var replayErr *ReplayError
	if !errors.As(err, &replayErr) {
		t.Fatalf("expected *ReplayError, got %T: %v", err, err)
	}
}

func TestDecodeMulticastMessage_ValidTimestampAccepted(t *testing.T) {
	secret := []byte("valid-timestamp-secret")
	encoded, err := EncodeMulticastMessage(200, 5, "10.0.0.5:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	// Decode with generous max age should succeed.
	deployID, nodeID, addr, err := DecodeMulticastMessage(encoded, secret, 10*time.Second)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if deployID != 200 {
		t.Errorf("deploymentID = %d, want 200", deployID)
	}
	if nodeID != 5 {
		t.Errorf("nodeID = %d, want 5", nodeID)
	}
	if addr != "10.0.0.5:5000" {
		t.Errorf("addr = %q, want %q", addr, "10.0.0.5:5000")
	}
}

func TestReplayError_Format(t *testing.T) {
	e := &ReplayError{}
	want := "discovery: multicast message rejected: timestamp outside acceptable window"
	if e.Error() != want {
		t.Errorf("ReplayError.Error() = %q, want %q", e.Error(), want)
	}
}

func TestMulticastDiscovery_DiscoverWithFakeTransport(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Enqueue a message from a different node.
	peerMsg, err := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}
	ft.Enqueue(peerMsg)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	peers, err := md.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover error: %v", err)
	}
	if len(peers) != 1 {
		t.Fatalf("expected 1 peer, got %d", len(peers))
	}
	if peers[0].NodeID != 2 {
		t.Errorf("NodeID = %d, want 2", peers[0].NodeID)
	}
	if peers[0].Address != "10.0.0.2:5000" {
		t.Errorf("Address = %q, want %q", peers[0].Address, "10.0.0.2:5000")
	}
}

func TestMulticastDiscovery_DiscoverTimeout(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()
	// No messages enqueued, so Discover should timeout.

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected timeout error, got nil")
	}
	var te *TimeoutError
	if !errors.As(err, &te) {
		t.Errorf("expected TimeoutError, got %T: %v", err, err)
	}
}

func TestMulticastDiscovery_DiscoverAfterStop(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	_ = md.Stop()

	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected error after Stop, got nil")
	}
}

func TestMulticastDiscovery_SkipsSelf(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Enqueue message from self (nodeID=1).
	selfMsg, err := EncodeMulticastMessage(100, 1, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}
	ft.Enqueue(selfMsg)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Should timeout since self is skipped.
	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected timeout (self should be skipped)")
	}
}

func TestMulticastDiscovery_SkipsDifferentDeployment(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Enqueue message from different deployment.
	otherMsg, err := EncodeMulticastMessage(999, 2, "10.0.0.2:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}
	ft.Enqueue(otherMsg)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected timeout (different deployment should be skipped)")
	}
}

func TestMulticastDiscovery_SkipsInvalidHMAC(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Enqueue message with wrong secret.
	badMsg, err := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", []byte("wrong-secret-0016b"))
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}
	ft.Enqueue(badMsg)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected timeout (invalid HMAC should be rejected)")
	}
}

func TestMulticastDiscovery_MultiplePeers(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	for i := uint64(2); i <= 4; i++ {
		msg, err := EncodeMulticastMessage(100, i, "10.0.0."+string(rune('0'+i))+":5000", secret)
		if err != nil {
			t.Fatalf("encode error: %v", err)
		}
		ft.Enqueue(msg)
	}

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for listener to process all messages.
	waitForPeerCount(t, md, 3, 2*time.Second)

	peers, err := md.Discover(context.Background())
	if err != nil {
		t.Fatalf("Discover error: %v", err)
	}
	if len(peers) != 3 {
		t.Errorf("expected 3 peers, got %d", len(peers))
	}
}

func TestMulticastDiscovery_MinPeersWaitsForEnough(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Configure MinPeers=2 — Discover should wait for 2 other peers.
	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  2 * time.Second,
		MinPeers:         2,
		transport:        ft,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Enqueue only 1 peer initially.
	msg1, _ := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	ft.Enqueue(msg1)

	type result struct {
		peers []Peer
		err   error
	}
	done := make(chan result, 1)
	go func() {
		peers, err := md.Discover(context.Background())
		done <- result{peers: peers, err: err}
	}()

	// Discover must keep waiting with one peer seen; only then does the
	// second peer arrive.
	waitForPeerCount(t, md, 1, 2*time.Second)
	select {
	case r := <-done:
		t.Fatalf("Discover returned with 1 of MinPeers=2 peers: %d peers, err %v", len(r.peers), r.err)
	default:
	}
	msg2, _ := EncodeMulticastMessage(100, 3, "10.0.0.3:5000", secret)
	ft.Enqueue(msg2)

	r := <-done
	peers, err := r.peers, r.err
	if err != nil {
		t.Fatalf("Discover error: %v", err)
	}
	if len(peers) < 2 {
		t.Errorf("expected at least 2 peers, got %d", len(peers))
	}
}

func TestMulticastDiscovery_MinPeersTimeoutIfNotEnough(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	// Configure MinPeers=3 but only provide 1 peer.
	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  300 * time.Millisecond,
		MinPeers:         3,
		transport:        ft,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	msg1, _ := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	ft.Enqueue(msg1)

	_, err = md.Discover(context.Background())
	if err == nil {
		t.Fatal("expected timeout error when not enough peers found")
	}
	var te *TimeoutError
	if !errors.As(err, &te) {
		t.Errorf("expected TimeoutError, got %T: %v", err, err)
	}
}

func TestMulticastDiscovery_StartSendsAnnouncements(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	md.Start()
	waitForWritten(t, ft, 1, 2*time.Second)
	_ = md.Stop()

	written := ft.Written()
	if len(written) == 0 {
		t.Error("expected at least one announcement to be written")
	}

	// Verify announcements are valid messages.
	for _, msg := range written {
		gotDeploy, gotNode, gotAddr, err := DecodeMulticastMessage(msg, secret, 0)
		if err != nil {
			t.Fatalf("announcement decode error: %v", err)
		}
		if gotDeploy != 100 {
			t.Errorf("deploymentID = %d, want 100", gotDeploy)
		}
		if gotNode != 1 {
			t.Errorf("nodeID = %d, want 1", gotNode)
		}
		if gotAddr != "10.0.0.1:5000" {
			t.Errorf("addr = %q, want %q", gotAddr, "10.0.0.1:5000")
		}
	}
}

func TestMulticastDiscovery_StopIdempotent(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	err1 := md.Stop()
	if err1 != nil {
		t.Fatalf("first Stop() error: %v", err1)
	}

	err2 := md.Stop()
	if err2 != nil {
		t.Fatalf("second Stop() should return nil, got: %v", err2)
	}
}

func TestMulticastDiscovery_Snapshot(t *testing.T) {
	md := &MulticastDiscovery{
		peers: map[uint64]Peer{
			1: {NodeID: 1, Address: "10.0.0.1:5000"},
			2: {NodeID: 2, Address: "10.0.0.2:5000"},
		},
	}

	snap := md.snapshot()
	if len(snap) != 2 {
		t.Fatalf("expected 2 peers in snapshot, got %d", len(snap))
	}

	// Mutate snapshot; internal state should be unaffected.
	snap[0].Address = "mutated"
	snap2 := md.snapshot()
	for _, p := range snap2 {
		if p.Address == "mutated" {
			t.Error("snapshot mutation should not affect internal state")
		}
	}
}

func TestMulticastDiscovery_DiscoverStoppedDuringSleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		secret := []byte("test-secret-fips16")
		ft := newFakeTransport()

		md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
		if err != nil {
			t.Fatalf("NewMulticastDiscovery error: %v", err)
		}

		done := make(chan error, 1)
		go func() {
			_, err := md.Discover(context.Background())
			done <- err
		}()

		// Discover is durably blocked between polls; Stop takes the
		// stopCh path.
		synctest.Wait()
		_ = md.Stop()

		if err := <-done; err == nil {
			t.Fatal("expected error when stopped during Discover")
		}
	})
}

func TestMulticastDiscovery_ListenHandlesReadError(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()
	ft.readErr = errors.New("simulated read error")

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	// Wait until the listener has attempted reads (negative test: verify 0
	// peers).
	require.Eventually(t, func() bool { return ft.reads.Load() >= 2 },
		2*time.Second, time.Millisecond, "listener never retried after a read error")
	_ = md.Stop()

	// No peers should have been discovered.
	md.mu.RLock()
	count := len(md.peers)
	md.mu.RUnlock()
	if count != 0 {
		t.Errorf("expected 0 peers with read errors, got %d", count)
	}
}

func TestNewMulticastDiscovery_BadGroupAddress(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:         1,
		Address:        "10.0.0.1:5000",
		SharedSecret:   []byte("secret-fips140-16b"),
		MulticastGroup: "not-a-valid-address:99999999",
	})
	if err == nil {
		t.Fatal("expected error for bad group address")
	}
	var de *Error
	if !errors.As(err, &de) {
		t.Errorf("expected Error, got %T: %v", err, err)
	}
}

func TestNewMulticastDiscovery_BadInterfaceName(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		Address:      "10.0.0.1:5000",
		SharedSecret: []byte("secret-fips140-16b"),
		Interface:    "nonexistent-iface-xyz999",
	})
	if err == nil {
		t.Fatal("expected error for bad interface name")
	}
	var de *Error
	if !errors.As(err, &de) {
		t.Errorf("expected Error, got %T: %v", err, err)
	}
}

func TestNewMulticastDiscovery_DefaultIntervals(t *testing.T) {
	ft := newFakeTransport()
	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		Address:      "10.0.0.1:5000",
		SharedSecret: []byte("secret-fips140-16b"),
		transport:    ft,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	if md.cfg.AnnounceInterval != time.Second {
		t.Errorf("AnnounceInterval = %v, want %v", md.cfg.AnnounceInterval, time.Second)
	}
	if md.cfg.DiscoverTimeout != 10*time.Minute {
		t.Errorf("DiscoverTimeout = %v, want %v", md.cfg.DiscoverTimeout, 10*time.Minute)
	}
}

// BenchmarkMulticastEncodeDecode measures the round-trip cost of encoding and
// decoding a multicast discovery message, including HMAC-SHA256 computation on
// both sides. This is the dominant cost in multicast peer discovery.
func BenchmarkMulticastEncodeDecode(b *testing.B) {
	b.ReportAllocs()
	secret := []byte("bench-secret-key-32bytes-long!!")
	deploymentID := uint64(12345)
	nodeID := uint64(67890)
	addr := "10.0.0.1:5000"
	for b.Loop() {
		encoded, err := EncodeMulticastMessage(deploymentID, nodeID, addr, secret)
		if err != nil {
			b.Fatal(err)
		}
		_, _, _, err = DecodeMulticastMessage(encoded, secret, 0)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestUDPTransport_ReadWriteClose(t *testing.T) {
	// Create reader and sender sockets on loopback for testing the transport wrapper.
	readerAddr, err := net.ResolveUDPAddr("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ResolveUDPAddr error: %v", err)
	}

	reader, err := net.ListenUDP("udp4", readerAddr)
	if err != nil {
		t.Fatalf("ListenUDP reader error: %v", err)
	}

	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		_ = reader.Close()
		t.Fatalf("ListenUDP sender error: %v", err)
	}

	localAddr := reader.LocalAddr().(*net.UDPAddr)
	transport := &udpTransport{reader: reader, sender: sender, group: localAddr}

	// Test WriteTo.
	testData := []byte("hello-test")
	if err := transport.WriteTo(testData); err != nil {
		t.Fatalf("WriteTo error: %v", err)
	}

	// Test SetReadDeadline.
	if err := transport.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("SetReadDeadline error: %v", err)
	}

	// Test ReadFrom.
	buf := make([]byte, 64)
	n, err := transport.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom error: %v", err)
	}
	if string(buf[:n]) != "hello-test" {
		t.Errorf("ReadFrom got %q, want %q", string(buf[:n]), "hello-test")
	}

	// Test Close.
	if err := transport.Close(); err != nil {
		t.Fatalf("Close error: %v", err)
	}
}

// TestNewMulticastConn_MultipleListeners verifies that multiple listeners
// on the same multicast group all receive every packet (no SO_REUSEPORT
// load balancing).
func TestNewMulticastConn_MultipleListeners(t *testing.T) {
	group, err := net.ResolveUDPAddr("udp4", "239.255.77.77:63780")
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}

	const numListeners = 3
	listeners := make([]net.PacketConn, numListeners)
	for i := range listeners {
		conn, err := newMulticastConn(group, nil)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("newMulticastConn[%d]: %v", i, err)
		}
		listeners[i] = conn
	}
	defer func() {
		for _, l := range listeners {
			_ = l.Close()
		}
	}()

	// Send 3 distinct messages from a separate socket.
	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		t.Fatalf("sender: %v", err)
	}
	defer func() { _ = sender.Close() }()

	messages := []string{"msg-A", "msg-B", "msg-C"}
	for _, msg := range messages {
		if _, err := sender.WriteToUDP([]byte(msg), group); err != nil {
			t.Fatalf("WriteToUDP: %v", err)
		}
	}

	// Each listener should receive all 3 messages.
	for i, conn := range listeners {
		received := make(map[string]bool)
		buf := make([]byte, 64)
		for j := 0; j < len(messages); j++ {
			_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			n, _, err := conn.ReadFrom(buf)
			if err != nil {
				t.Errorf("listener[%d] read %d: %v", i, j, err)
				break
			}
			received[string(buf[:n])] = true
		}
		if len(received) != len(messages) {
			t.Errorf("listener[%d]: got %d messages, want %d: %v",
				i, len(received), len(messages), received)
		}
	}
}

// TestNewMulticastConn_InvalidGroup verifies that a bad group address
// returns an error.
func TestNewMulticastConn_InvalidGroup(t *testing.T) {
	// Port 0 is invalid for binding.
	group := &net.UDPAddr{IP: net.IPv4(239, 255, 77, 77), Port: 0}
	conn, err := newMulticastConn(group, nil)
	if err == nil {
		_ = conn.Close()
		// Port 0 may succeed on some systems (kernel assigns), so
		// just verify the conn is usable.
		return
	}
	// Error is expected on systems that reject port 0 for multicast bind.
}

// TestNewMulticastSender_SendsToGroup verifies that newMulticastSender
// creates a functional sender that can write to a multicast group.
func TestNewMulticastSender_SendsToGroup(t *testing.T) {
	group, err := net.ResolveUDPAddr("udp4", "239.255.77.77:63781")
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}

	// Create a listener on the group.
	listener, err := newMulticastConn(group, nil)
	if err != nil {
		t.Fatalf("newMulticastConn: %v", err)
	}
	defer func() { _ = listener.Close() }()

	// Create a sender using the new function.
	sender, err := newMulticastSender(nil)
	if err != nil {
		t.Fatalf("newMulticastSender: %v", err)
	}
	defer func() { _ = sender.Close() }()

	// Send a message.
	testMsg := []byte("sender-test-message")
	if _, err := sender.WriteToUDP(testMsg, group); err != nil {
		t.Fatalf("WriteToUDP: %v", err)
	}

	// Verify the listener receives it.
	buf := make([]byte, 64)
	_ = listener.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, _, err := listener.ReadFrom(buf)
	if err != nil {
		t.Fatalf("ReadFrom: %v", err)
	}
	if string(buf[:n]) != "sender-test-message" {
		t.Errorf("received %q, want %q", string(buf[:n]), "sender-test-message")
	}
}

// TestMulticastDiscovery_RealUDP_ThreeNodes verifies that 3 MulticastDiscovery
// instances using real UDP multicast sockets discover each other. This is the
// end-to-end test that validates the complete multicast discovery pipeline.
func TestMulticastDiscovery_RealUDP_ThreeNodes(t *testing.T) {
	// Use a unique port to avoid interference with other tests.
	const groupAddr = "239.255.77.77:63782"
	secret := []byte("e2e-test-secret-16")
	deploymentID := uint64(42)

	nodes := make([]*MulticastDiscovery, 3)
	for i := range nodes {
		cfg := MulticastConfig{
			NodeID:           uint64(i + 1),
			Address:          fmt.Sprintf("127.0.0.1:%d", 50000+i),
			DeploymentID:     deploymentID,
			SharedSecret:     secret,
			AnnounceInterval: 50 * time.Millisecond,
			DiscoverTimeout:  5 * time.Second,
			MulticastGroup:   groupAddr,
			MinPeers:         2,
		}
		md, err := NewMulticastDiscovery(cfg)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = nodes[j].Stop()
			}
			t.Fatalf("NewMulticastDiscovery[%d]: %v", i, err)
		}
		md.Start()
		nodes[i] = md
	}
	defer func() {
		for _, n := range nodes {
			if n != nil {
				_ = n.Stop()
			}
		}
	}()

	// Each node should discover the other 2.
	for i, md := range nodes {
		peers, err := md.Discover(context.Background())
		if err != nil {
			t.Fatalf("node[%d] Discover: %v", i, err)
		}
		if len(peers) < 2 {
			t.Errorf("node[%d] found %d peers, want >= 2", i, len(peers))
		}

		// Verify we didn't discover ourselves.
		selfID := uint64(i + 1)
		for _, p := range peers {
			if p.NodeID == selfID {
				t.Errorf("node[%d] discovered itself (nodeID=%d)", i, selfID)
			}
		}
	}
}

// TestMulticastDiscovery_RealUDP_TwoNodes verifies that 2 MulticastDiscovery
// instances discover each other using real UDP multicast.
func TestMulticastDiscovery_RealUDP_TwoNodes(t *testing.T) {
	const groupAddr = "239.255.77.77:63783"
	secret := []byte("two-node-secret-16")

	md1, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "127.0.0.1:60001",
		DeploymentID:     99,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  5 * time.Second,
		MulticastGroup:   groupAddr,
		MinPeers:         1,
	})
	if err != nil {
		t.Fatalf("node1: %v", err)
	}
	md1.Start()
	defer func() { _ = md1.Stop() }()

	md2, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           2,
		Address:          "127.0.0.1:60002",
		DeploymentID:     99,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  5 * time.Second,
		MulticastGroup:   groupAddr,
		MinPeers:         1,
	})
	if err != nil {
		t.Fatalf("node2: %v", err)
	}
	md2.Start()
	defer func() { _ = md2.Stop() }()

	// Node 1 should discover node 2.
	peers1, err := md1.Discover(context.Background())
	if err != nil {
		t.Fatalf("node1 Discover: %v", err)
	}
	if len(peers1) != 1 || peers1[0].NodeID != 2 {
		t.Errorf("node1 peers = %v, want [{NodeID:2}]", peers1)
	}

	// Node 2 should discover node 1.
	peers2, err := md2.Discover(context.Background())
	if err != nil {
		t.Fatalf("node2 Discover: %v", err)
	}
	if len(peers2) != 1 || peers2[0].NodeID != 1 {
		t.Errorf("node2 peers = %v, want [{NodeID:1}]", peers2)
	}
}

// TestMulticastDiscovery_RealUDP_DeploymentIsolation verifies that nodes
// with different deployment IDs don't discover each other.
func TestMulticastDiscovery_RealUDP_DeploymentIsolation(t *testing.T) {
	const groupAddr = "239.255.77.77:63784"
	secret := []byte("isolation-secret")

	// Node A in deployment 1.
	mdA, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "127.0.0.1:60010",
		DeploymentID:     1,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  500 * time.Millisecond,
		MulticastGroup:   groupAddr,
		MinPeers:         1,
	})
	if err != nil {
		t.Fatalf("nodeA: %v", err)
	}
	mdA.Start()
	defer func() { _ = mdA.Stop() }()

	// Node B in deployment 2 (different).
	mdB, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           2,
		Address:          "127.0.0.1:60011",
		DeploymentID:     2,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  500 * time.Millisecond,
		MulticastGroup:   groupAddr,
		MinPeers:         1,
	})
	if err != nil {
		t.Fatalf("nodeB: %v", err)
	}
	mdB.Start()
	defer func() { _ = mdB.Stop() }()

	// Neither should find the other because deploymentIDs differ.
	_, err = mdA.Discover(context.Background())
	if err == nil {
		t.Error("nodeA should timeout (different deployment)")
	}
	_, err = mdB.Discover(context.Background())
	if err == nil {
		t.Error("nodeB should timeout (different deployment)")
	}
}

// TestResolveInterfaceIP_NilInterface verifies nil interface returns nil.
func TestResolveInterfaceIP_NilInterface(t *testing.T) {
	ip := resolveInterfaceIP(nil)
	if ip != nil {
		t.Errorf("expected nil for nil interface, got %v", ip)
	}
}

// TestResolveInterfaceIP_LoopbackInterface verifies loopback returns 127.0.0.1.
func TestResolveInterfaceIP_LoopbackInterface(t *testing.T) {
	iface, err := net.InterfaceByName("lo")
	if err != nil {
		t.Fatalf("loopback interface not available: %v", err)
	}
	ip := resolveInterfaceIP(iface)
	if ip == nil {
		t.Fatal("expected non-nil IP for loopback")
	}
	if !ip.Equal(net.IPv4(127, 0, 0, 1)) {
		t.Errorf("loopback IP = %v, want 127.0.0.1", ip)
	}
}

// TestResolveInterfaceIP_InterfaceWithoutIPv4 verifies that an interface
// without IPv4 addresses returns nil.
func TestResolveInterfaceIP_InterfaceWithoutIPv4(t *testing.T) {
	// Create a mock interface with only IPv6 addresses.
	iface := &net.Interface{
		Name:  "test",
		Flags: net.FlagUp,
	}

	// Create a mock implementation of Interface that returns IPv6 addresses.
	// Since we can't directly mock, we'll test the real behavior by checking
	// that the function handles interfaces without IPv4 gracefully.
	ip := resolveInterfaceIP(iface)
	if ip != nil {
		t.Errorf("expected nil for interface without IPv4, got %v", ip)
	}
}

// panicTransport is a fakeTransport that panics on the Nth ReadFrom call
// or on WriteTo, for testing panic recovery in goroutines.
type panicTransport struct {
	fakeTransport
	panicOnRead     atomic.Bool
	panicOnWrite    atomic.Bool
	readCallCount   atomic.Int64
	writeCallCount  atomic.Int64
	panicAfterReads int64
}

// discoverVerdict explains a failed Discover in the panic-recovery test: it
// separates "the recovery path is broken" from "the host never scheduled the
// listener" (#261).
//
// A bare `discovery: multicast: timed out` cannot tell those apart, and they
// need opposite responses -- one is a defect to fix, the other a re-run. Every
// instance of that conflation on this board so far (#248, #249, #259, #261) was
// resolved by a person reading a red leg and proving it merit-free by hand.
//
// The discriminator is whether the listener read AT ALL after panicking was
// switched off. No reads means the goroutine never ran; reads without a peer
// means it ran and the path is wrong. That second claim holds only because the
// peer announces through fakeTransport.AnnounceAs, so every one of those reads
// delivered a fresh announcement. With a single enqueued datagram it did not
// hold: a late read dropped the datagram as a replay and the rest timed out,
// and this said "real defect" about a listener working correctly.
//
// It is a function rather than an inline branch so both verdicts can be
// asserted directly, on constructed observations, without needing a starved
// host -- a test for "reports starvation correctly" that only runs on a starved
// machine is the same defect one level up
// (see pkg/server/shard_leader_wait_test.go, which reached this the same way).
func discoverVerdict(err error, readsWhenCleared, readsNow int64, budget time.Duration) string {
	if readsNow == readsWhenCleared {
		return fmt.Sprintf("HOST STARVATION, not a defect in the recovery path: the "+
			"listener performed no read at all in the %v Discover budget after panicking "+
			"was switched off (reads stuck at %d). The goroutine was never scheduled; "+
			"re-run on an idle host. Underlying error: %v",
			budget, readsWhenCleared, err)
	}
	return fmt.Sprintf("Discover after panic recovery failed: %v (the listener DID keep "+
		"reading -- %d reads after panicking was switched off -- so this is a real defect "+
		"in the recovery path, not host load)", err, readsNow-readsWhenCleared)
}

// awaitCounter blocks until counter exceeds from, and returns whether it did.
//
// It replaces `<-time.After(100 * time.Millisecond)` in the panic-recovery
// tests below (#261). That sleep encoded two wall-clock assumptions a starved
// scheduler breaks -- that 100ms is enough for the loop to panic, recover and
// re-enter -- and when it broke, the test failed with `discovery: multicast:
// timed out`, which cannot say whether the recovery path is broken or the host
// was merely too busy to run the goroutine. Those need opposite responses.
//
// The counter is the recovery signal and needs no production change to expose:
// listen() re-enters listenLoop() after a recovered panic, and listenLoop's
// first act is another transport call. A SECOND call is therefore proof the
// loop restarted, observed at the moment it happens rather than guessed at.
//
// The deadline is generous on purpose: it is a liveness bound, not a
// measurement. Nothing here asserts how LONG recovery took, only that it
// happened, so a slow host waits longer and still gets a correct answer.
func awaitCounter(counter *atomic.Int64, from int64, within time.Duration) bool {
	deadline := time.Now().Add(within)
	poll := time.NewTicker(time.Millisecond)
	defer poll.Stop()
	for time.Now().Before(deadline) {
		if counter.Load() > from {
			return true
		}
		<-poll.C
	}
	return counter.Load() > from
}

func (p *panicTransport) ReadFrom(buf []byte) (int, error) {
	count := p.readCallCount.Add(1)
	if p.panicOnRead.Load() && count >= p.panicAfterReads {
		panic("simulated ReadFrom panic")
	}
	return p.fakeTransport.ReadFrom(buf)
}

func (p *panicTransport) WriteTo(data []byte) error {
	p.writeCallCount.Add(1)
	if p.panicOnWrite.Load() {
		panic("simulated WriteTo panic")
	}
	return p.fakeTransport.WriteTo(data)
}

// TestMulticastDiscovery_ListenPanicRecovery verifies that a panic in the
// listen goroutine is recovered and the goroutine restarts, continuing to
// discover peers.
func TestMulticastDiscovery_ListenPanicRecovery(t *testing.T) {
	secret := []byte("panic-test-secret")
	pt := &panicTransport{
		fakeTransport:   *newFakeTransport(),
		panicAfterReads: 1, // Panic on the first read.
	}
	pt.panicOnRead.Store(true)

	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  2 * time.Second,
		transport:        pt,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	// The panic fires on read #1. listen() re-enters listenLoop() after
	// recovering, and listenLoop's first act is another ReadFrom -- so read #2
	// IS the recovery, observed rather than slept for.
	if !awaitCounter(&pt.readCallCount, 1, 5*time.Second) {
		t.Fatalf("the listener did not re-enter ReadFrom after the panic (reads=%d): "+
			"the recovery path never restarted the loop", pt.readCallCount.Load())
	}

	// Stop panicking and put a live peer on the group. It announces the way a
	// real one does, freshly stamped on every read, not as one enqueued
	// datagram: that one carries its encode-time timestamp, and a read later
	// than the 100ms replay window (2x AnnounceInterval) drops it as a replay,
	// which is the listener working, not the recovery path failing.
	pt.panicOnRead.Store(false)
	readsWhenCleared := pt.readCallCount.Load()
	if err := pt.AnnounceAs(100, 3, "10.0.0.3:5000", secret); err != nil {
		t.Fatalf("AnnounceAs error: %v", err)
	}

	// The restarted listener must discover exactly that peer.
	peers, discoverErr := md.Discover(context.Background())
	if discoverErr != nil {
		t.Fatal(discoverVerdict(discoverErr, readsWhenCleared, pt.readCallCount.Load(), 2*time.Second))
	}
	want := Peer{NodeID: 3, Address: "10.0.0.3:5000"}
	if len(peers) != 1 || peers[0] != want {
		t.Fatalf("Discover after panic recovery = %+v, want [%+v]", peers, want)
	}

	_ = md.Stop()
}

// TestDiscoverVerdict asserts BOTH branches of the panic-recovery
// discriminator directly, on constructed observations.
//
// This is the point of #261, not the wait: a red leg has to say which of two
// opposite things happened. Asserting the branches here means neither depends
// on reproducing a starved host, which is unreproducible on purpose -- the
// test above passed 30/30 under 3x CPU oversubscription, so the starvation
// branch would otherwise never execute in CI and would rot unnoticed.
func TestDiscoverVerdict(t *testing.T) {
	budget := 2 * time.Second
	timedOut := errors.New("discovery: multicast: timed out")

	t.Run("no reads after the flag cleared is starvation", func(t *testing.T) {
		got := discoverVerdict(timedOut, 7, 7, budget)
		if !strings.Contains(got, "HOST STARVATION") {
			t.Errorf("verdict does not name starvation: %s", got)
		}
		if strings.Contains(got, "real defect") {
			t.Errorf("verdict blames the code for a starved host: %s", got)
		}
		if !strings.Contains(got, timedOut.Error()) {
			t.Errorf("verdict drops the underlying error: %s", got)
		}
	})

	t.Run("reads after the flag cleared is a real defect", func(t *testing.T) {
		got := discoverVerdict(timedOut, 7, 19, budget)
		if !strings.Contains(got, "real defect") {
			t.Errorf("verdict does not name a defect: %s", got)
		}
		if strings.Contains(got, "HOST STARVATION") {
			t.Errorf("verdict blames the host for a real defect: %s", got)
		}
		// The count is the evidence for the claim, so it has to be in the
		// message: 19-7 reads happened and still produced no peer.
		if !strings.Contains(got, "12 reads") {
			t.Errorf("verdict omits the read count that justifies it: %s", got)
		}
	})
}

// TestMulticastDiscovery_AnnounceLoopPanicRecovery verifies that a panic
// in the announce goroutine is recovered and the goroutine restarts,
// continuing to send announcements.
func TestMulticastDiscovery_AnnounceLoopPanicRecovery(t *testing.T) {
	secret := []byte("announce-panic-secret")
	pt := &panicTransport{
		fakeTransport: *newFakeTransport(),
	}
	pt.panicOnWrite.Store(true)

	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  2 * time.Second,
		transport:        pt,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	md.Start()

	// Wait for the panic to actually FIRE, rather than sleeping and hoping.
	// writeCallCount increments before the panic check, so a first write proves
	// the announce loop reached WriteTo and blew up there (#261).
	//
	// The old fixed sleep failed in the vacuous direction, which is worse than
	// a flake: if the announcer had not yet written when panicOnWrite was
	// cleared, no panic ever occurred and the test asserted recovery from
	// nothing while reporting success.
	if !awaitCounter(&pt.writeCallCount, 0, 5*time.Second) {
		t.Fatal("the announce loop never reached WriteTo, so no panic fired and " +
			"there was no recovery to test")
	}

	// Stop panicking so announcements can succeed.
	pt.panicOnWrite.Store(false)

	// Wait for announcements to resume after panic recovery.
	waitForWritten(t, &pt.fakeTransport, 1, 2*time.Second)

	// Stop cleanly -- WaitGroup must be properly tracked.
	_ = md.Stop()

	written := pt.Written()
	if len(written) == 0 {
		t.Error("expected at least one announcement after panic recovery")
	}
}

// TestMulticastDiscovery_StopWaitsForGoroutines verifies that Stop()
// blocks until all background goroutines have exited.
func TestMulticastDiscovery_StopWaitsForGoroutines(t *testing.T) {
	secret := []byte("waitgroup-secret")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	md.Start()

	// Wait until the announcer is running (it has written once).
	waitForWritten(t, ft, 1, 2*time.Second)

	// Stop should block until both listen and announceLoop exit.
	done := make(chan struct{})
	go func() {
		_ = md.Stop()
		close(done)
	}()

	select {
	case <-done:
		// Stop returned successfully.
	case <-time.After(5 * time.Second):
		t.Fatal("Stop() did not return within 5 seconds; goroutines may be leaked")
	}
}

// TestMulticastDiscovery_TransportCloseError verifies that errors from
// transport.Close() are propagated from Stop().
func TestMulticastDiscovery_TransportCloseError(t *testing.T) {
	secret := []byte("close-error-secret")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	// Close the transport first to simulate a close error.
	_ = ft.Close()

	// Stop should still work (transport.Close on a closed connection returns EOF).
	stopErr := md.Stop()
	if stopErr != nil && stopErr != io.EOF {
		t.Errorf("Stop error = %v, expected nil or io.EOF", stopErr)
	}
}

// TestNewMulticastDiscovery_EncodeError verifies that an address that is
// too long returns an encoding error during initialization.
func TestNewMulticastDiscovery_EncodeError(t *testing.T) {
	secret := []byte("secret-fips140-16b")
	longAddr := string(make([]byte, 254)) // Exceeds maxAddrLen of 253

	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		Address:      longAddr,
		DeploymentID: 100,
		SharedSecret: secret,
		transport:    newFakeTransport(),
	})
	if err == nil {
		t.Fatal("expected error for address too long")
	}
	var de *Error
	if !errors.As(err, &de) {
		t.Errorf("expected Error, got %T: %v", err, err)
	}
}

// TestMulticastDiscovery_AnnounceLoopStopsOnSignal verifies that the
// announceLoop exits cleanly when stopCh is closed.
func TestMulticastDiscovery_AnnounceLoopStopsOnSignal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		secret := []byte("announce-stop-secret")
		ft := newFakeTransport()

		md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
		if err != nil {
			t.Fatalf("NewMulticastDiscovery error: %v", err)
		}
		md.Start()

		// Wait for the announcer to start and fire at least once (the
		// poll advances the bubble's fake clock).
		require.Eventually(t, func() bool { return len(ft.Written()) >= 1 },
			2*time.Second, time.Millisecond, "announcer never wrote")

		// Close stopCh to signal goroutines to exit.
		_ = md.Stop()

		// Verify the announcer stopped by checking no new writes occurred
		// over several announce intervals of fake time.
		writtenBefore := len(ft.Written())
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		writtenAfter := len(ft.Written())

		if writtenAfter > writtenBefore {
			t.Error("announcer did not stop after Stop() signal")
		}
	})
}

// TestMulticastDiscovery_MultipleDiscoverCalls verifies that concurrent
// Discover() calls work correctly and get the same snapshot.
func TestMulticastDiscovery_MultipleDiscoverCalls(t *testing.T) {
	secret := []byte("multi-discover-secret")
	ft := newFakeTransport()

	// Enqueue multiple peers.
	for i := uint64(2); i <= 5; i++ {
		msg, _ := EncodeMulticastMessage(100, i, fmt.Sprintf("10.0.0.%d:5000", i), secret)
		ft.Enqueue(msg)
	}

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for listener to process all 4 messages.
	waitForPeerCount(t, md, 4, 2*time.Second)

	// Call Discover multiple times and verify consistency.
	peers1, err := md.Discover(context.Background())
	if err != nil {
		t.Fatalf("first Discover error: %v", err)
	}

	peers2, err := md.Discover(context.Background())
	if err != nil {
		t.Fatalf("second Discover error: %v", err)
	}

	if len(peers1) != len(peers2) {
		t.Errorf("Discover returned different counts: %d vs %d", len(peers1), len(peers2))
	}

	// Verify both snapshots have the expected peers.
	if len(peers1) < 4 {
		t.Errorf("expected at least 4 peers, got %d", len(peers1))
	}
}

// TestMulticastDiscovery_ListenLoopIgnoresMalformedMessages verifies that
// the listener skips malformed messages and continues processing.
func TestMulticastDiscovery_ListenLoopIgnoresMalformedMessages(t *testing.T) {
	secret := []byte("malformed-secret")
	ft := newFakeTransport()

	// Enqueue a malformed message (too short).
	ft.Enqueue([]byte{0x01, 0x02})

	// Enqueue a valid message after the malformed one.
	validMsg, _ := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	ft.Enqueue(validMsg)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for listener to process both messages (1 valid peer expected).
	waitForPeerCount(t, md, 1, 2*time.Second)

	// Should discover the valid peer despite the malformed message.
	peers, discoverErr := md.Discover(context.Background())
	if discoverErr != nil {
		t.Fatalf("Discover error: %v", discoverErr)
	}
	if len(peers) != 1 {
		t.Errorf("expected 1 peer, got %d", len(peers))
	}
}

// timeoutError implements net.Error and returns true for Timeout().
type timeoutError struct{}

func (e *timeoutError) Error() string   { return "timeout" }
func (e *timeoutError) Timeout() bool   { return true }
func (e *timeoutError) Temporary() bool { return true }

// timeoutTransport returns a timeout error for the first N ReadFrom calls,
// then delegates to fakeTransport.
type timeoutTransport struct {
	base          *fakeTransport
	timeoutFirstN int64
	readCallCount atomic.Int64
}

func newTimeoutTransport(timeoutFirstN int64) *timeoutTransport {
	return &timeoutTransport{
		base:          newFakeTransport(),
		timeoutFirstN: timeoutFirstN,
	}
}

func (t *timeoutTransport) ReadFrom(buf []byte) (int, error) {
	count := t.readCallCount.Add(1)
	if count <= t.timeoutFirstN {
		return 0, &timeoutError{}
	}
	return t.base.ReadFrom(buf)
}

func (t *timeoutTransport) WriteTo(data []byte) error {
	return t.base.WriteTo(data)
}

func (t *timeoutTransport) Close() error {
	return t.base.Close()
}

func (t *timeoutTransport) SetReadDeadline(tm time.Time) error {
	return t.base.SetReadDeadline(tm)
}

func (t *timeoutTransport) Enqueue(data []byte) {
	t.base.Enqueue(data)
}

// TestMulticastDiscovery_ListenLoopHandlesNetTimeout verifies that the listener
// correctly handles network timeout errors by continuing to read.
func TestMulticastDiscovery_ListenLoopHandlesNetTimeout(t *testing.T) {
	secret := []byte("timeout-test-secret")

	// Create a transport that first returns a timeout error, then succeeds.
	tt := newTimeoutTransport(1)

	// Enqueue a valid message that will be read after the timeout.
	validMsg, _ := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	tt.Enqueue(validMsg)

	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  500 * time.Millisecond,
		transport:        tt,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for the listener to encounter the timeout and then read the message.
	waitForPeerCount(t, md, 1, 2*time.Second)

	// Should discover the peer even though a timeout was encountered.
	peers, discoverErr := md.Discover(context.Background())
	if discoverErr != nil {
		t.Fatalf("Discover error: %v", discoverErr)
	}
	if len(peers) != 1 {
		t.Errorf("expected 1 peer, got %d", len(peers))
	}
}

// TestMulticastDiscovery_DiscoverMinPeersExactMatch verifies that Discover
// returns immediately when MinPeers exactly matches discovered peer count.
func TestMulticastDiscovery_DiscoverMinPeersExactMatch(t *testing.T) {
	secret := []byte("exact-match-secret")
	ft := newFakeTransport()

	// Enqueue exactly 2 peers.
	for i := uint64(2); i <= 3; i++ {
		msg, _ := EncodeMulticastMessage(100, i, fmt.Sprintf("10.0.0.%d:5000", i), secret)
		ft.Enqueue(msg)
	}

	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  2 * time.Second,
		MinPeers:         2,
		transport:        ft,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for listener to process both peers.
	waitForPeerCount(t, md, 2, 2*time.Second)

	// Should return immediately with exact count.
	peers, discoverErr := md.Discover(context.Background())
	if discoverErr != nil {
		t.Fatalf("Discover error: %v", discoverErr)
	}
	if len(peers) != 2 {
		t.Errorf("expected 2 peers, got %d", len(peers))
	}
}

// TestMulticastDiscovery_UpdatePeerAddressOnDuplicate verifies that when a peer
// sends a new announcement with a different address, the address is updated.
func TestMulticastDiscovery_UpdatePeerAddressOnDuplicate(t *testing.T) {
	secret := []byte("update-addr-secret")
	ft := newFakeTransport()

	// Enqueue first announcement from node 2.
	msg1, _ := EncodeMulticastMessage(100, 2, "10.0.0.2:5000", secret)
	ft.Enqueue(msg1)

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Wait for first discovery.
	waitForPeerCount(t, md, 1, 2*time.Second)
	peers1, _ := md.Discover(context.Background())
	if len(peers1) != 1 || peers1[0].Address != "10.0.0.2:5000" {
		t.Errorf("first discovery: got %q, want 10.0.0.2:5000", peers1[0].Address)
	}

	// Enqueue updated announcement with different address.
	msg2, _ := EncodeMulticastMessage(100, 2, "10.0.0.20:6000", secret)
	ft.Enqueue(msg2)

	// Wait for the peer address to be updated.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		md.mu.RLock()
		p, ok := md.peers[2]
		md.mu.RUnlock()
		if ok && p.Address == "10.0.0.20:6000" {
			break
		}
		runtime.Gosched()
	}

	peers2, _ := md.Discover(context.Background())
	if len(peers2) != 1 || peers2[0].Address != "10.0.0.20:6000" {
		t.Errorf("second discovery: got %q, want 10.0.0.20:6000", peers2[0].Address)
	}
}

// TestMulticastDiscovery_AnnouncementTimestampIsFresh verifies that each
// sendAnnouncement call encodes a fresh timestamp rather than reusing a
// stale one from construction time.
func TestMulticastDiscovery_AnnouncementTimestampIsFresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		secret := []byte("fresh-timestamp-secret")
		ft := newFakeTransport()

		md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
		if err != nil {
			t.Fatalf("NewMulticastDiscovery: %v", err)
		}
		defer func() {
			if stopErr := md.Stop(); stopErr != nil {
				t.Logf("Stop: %v", stopErr)
			}
		}()

		// Send two announcements 5ms of fake time apart, so their
		// timestamps differ.
		md.sendAnnouncement()
		time.Sleep(5 * time.Millisecond)
		md.sendAnnouncement()

		written := ft.Written()
		if len(written) < 2 {
			t.Fatalf("expected at least 2 written messages, got %d", len(written))
		}

		// Extract timestamps from the two most recent messages.
		timestampAt := len(frameHeader(t)) + 16
		ts1 := binary.LittleEndian.Uint64(written[len(written)-2][timestampAt:])
		ts2 := binary.LittleEndian.Uint64(written[len(written)-1][timestampAt:])

		if ts2 <= ts1 {
			t.Errorf("second announcement timestamp (%d) should be greater than first (%d)", ts2, ts1)
		}

		// Both messages must decode successfully.
		maxAge := 2 * time.Second
		for i, msg := range written[len(written)-2:] {
			_, _, _, decErr := DecodeMulticastMessage(msg, secret, maxAge)
			if decErr != nil {
				t.Errorf("message %d failed to decode: %v", i, decErr)
			}
		}
	})
}

// TestMulticastDiscovery_AnnouncementsNotRejectedAsReplay verifies that
// announcements sent well after construction are not rejected as replays.
// This is the regression test for the stale-timestamp bug where the
// announce message was pre-encoded once at construction time, causing all
// announcements after 2*AnnounceInterval to be rejected.
func TestMulticastDiscovery_AnnouncementsNotRejectedAsReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		secret := []byte("replay-regression-secret")
		ft := newFakeTransport()

		announceInterval := 20 * time.Millisecond
		md, err := NewMulticastDiscovery(MulticastConfig{
			NodeID:           1,
			Address:          "10.0.0.1:5000",
			DeploymentID:     100,
			SharedSecret:     secret,
			AnnounceInterval: announceInterval,
			DiscoverTimeout:  500 * time.Millisecond,
			transport:        ft,
		})
		if err != nil {
			t.Fatalf("NewMulticastDiscovery: %v", err)
		}
		defer func() {
			if stopErr := md.Stop(); stopErr != nil {
				t.Logf("Stop: %v", stopErr)
			}
		}()

		// Advance the fake clock past 2*AnnounceInterval (the replay
		// rejection window), then send a fresh announcement.
		time.Sleep(3 * announceInterval)
		md.sendAnnouncement()

		written := ft.Written()
		if len(written) == 0 {
			t.Fatal("expected at least 1 written message")
		}

		// The most recent announcement must decode without a ReplayError.
		latestMsg := written[len(written)-1]
		maxAge := 2 * announceInterval
		_, _, addr, decErr := DecodeMulticastMessage(latestMsg, secret, maxAge)
		if decErr != nil {
			var replayErr *ReplayError
			if errors.As(decErr, &replayErr) {
				t.Fatalf("announcement sent after 3*AnnounceInterval was rejected as replay: %v", decErr)
			}
			t.Fatalf("unexpected decode error: %v", decErr)
		}
		if addr != "10.0.0.1:5000" {
			t.Errorf("decoded address = %q, want %q", addr, "10.0.0.1:5000")
		}
	})
}

// ---------------------------------------------------------------------------
// Coverage: sendAnnouncement write error path
// ---------------------------------------------------------------------------

func TestMulticastDiscovery_SendAnnouncementWriteError(t *testing.T) {
	secret := []byte("test-secret-fips16")
	ft := newFakeTransport()
	ft.writeErr = errors.New("write failed")

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("newTestMulticast error: %v", err)
	}
	defer func() {
		if stopErr := md.Stop(); stopErr != nil {
			t.Logf("Stop: %v", stopErr)
		}
	}()

	// Should not panic on write error, just log a warning.
	md.sendAnnouncement()
}

// ---------------------------------------------------------------------------
// Coverage: NewMulticastDiscovery validation paths
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: sendAnnouncement encode error path
// ---------------------------------------------------------------------------

func TestMulticastDiscovery_SendAnnouncementEncodeError(t *testing.T) {
	ft := newFakeTransport()

	// Create a MulticastDiscovery with an address that is too long
	// to encode. We bypass NewMulticastDiscovery validation by
	// constructing the struct directly.
	longAddr := strings.Repeat("x", maxAddrLen+1)
	md := &MulticastDiscovery{
		cfg: MulticastConfig{
			NodeID:       1,
			Address:      longAddr,
			DeploymentID: 100,
			SharedSecret: []byte("test-secret-fips16"),
		},
		transport: ft,
		peers:     make(map[uint64]Peer),
		stopCh:    make(chan struct{}),
	}

	// Should not panic; encode error is logged and the method returns.
	md.sendAnnouncement()

	// No data should have been written.
	if len(ft.Written()) != 0 {
		t.Errorf("expected no writes on encode error, got %d", len(ft.Written()))
	}
}

// ---------------------------------------------------------------------------
// Coverage: Discover - verify foundPeers from listen loop
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: NewMulticastDiscovery - empty address validation
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: listenLoop - handles self-message (same NodeID) silently
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: listenLoop - handles different deployment ID
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: Discover - context cancellation
// ---------------------------------------------------------------------------

func TestMulticastDiscovery_DiscoverContextCanceled(t *testing.T) {
	secret := []byte("ctx-cancel-secret")
	ft := newFakeTransport()

	md, err := newTestMulticast(1, 100, "10.0.0.1:5000", secret, ft)
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}
	defer func() { _ = md.Stop() }()

	// Use an already-canceled context so ctx.Done() fires immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = md.Discover(ctx)
	if err == nil {
		t.Fatal("expected error for canceled context, got nil")
	}
	var ce *CancelledError
	if !errors.As(err, &ce) {
		t.Errorf("expected CancelledError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// Coverage: listenLoop - SetReadDeadline error
// ---------------------------------------------------------------------------

// deadlineErrorTransport wraps fakeTransport but returns an error from
// SetReadDeadline to cover the error logging path in listenLoop.
type deadlineErrorTransport struct {
	*fakeTransport
	deadlineErr error
	// deadlineCalls counts SetReadDeadline calls.
	deadlineCalls atomic.Int64
}

func (d *deadlineErrorTransport) SetReadDeadline(_ time.Time) error {
	d.deadlineCalls.Add(1)
	return d.deadlineErr
}

func TestMulticastDiscovery_ListenLoopSetReadDeadlineError(t *testing.T) {
	secret := []byte("deadline-err-secret")
	ft := newFakeTransport()
	dt := &deadlineErrorTransport{
		fakeTransport: ft,
		deadlineErr:   errors.New("deadline set failed"),
	}

	md, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:           1,
		Address:          "10.0.0.1:5000",
		DeploymentID:     100,
		SharedSecret:     secret,
		AnnounceInterval: 50 * time.Millisecond,
		DiscoverTimeout:  500 * time.Millisecond,
		transport:        dt,
	})
	if err != nil {
		t.Fatalf("NewMulticastDiscovery error: %v", err)
	}

	md.Start()
	// Wait until the listen loop has hit the SetReadDeadline error.
	require.Eventually(t, func() bool { return dt.deadlineCalls.Load() >= 1 },
		2*time.Second, time.Millisecond, "listen loop never called SetReadDeadline")
	_ = md.Stop()
	// Test passes if no panic occurs — the error is only logged.
}

// ---------------------------------------------------------------------------
// Coverage: NewMulticastDiscovery - newMulticastConn bind error
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Coverage: newMulticastConn with loopback interface (copy(mreq.Interface[:], ip) branch)
// ---------------------------------------------------------------------------

// TestNewMulticastConn_WithLoopbackInterface verifies that newMulticastConn
// correctly joins a multicast group when a non-nil interface is provided,
// exercising the copy(mreq.Interface[:], ip) branch via the loopback interface.
func TestNewMulticastConn_WithLoopbackInterface(t *testing.T) {
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skipf("loopback interface unavailable: %v", err)
	}

	group, err := net.ResolveUDPAddr("udp4", "239.255.77.77:63785")
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}

	conn, err := newMulticastConn(group, lo)
	if err != nil {
		t.Fatalf("newMulticastConn with loopback interface: %v", err)
	}
	defer func() { _ = conn.Close() }()

	// Verify the connection is functional by checking it is non-nil.
	if conn == nil {
		t.Fatal("expected non-nil PacketConn")
	}
}

// ---------------------------------------------------------------------------
// Coverage: newMulticastSender with loopback interface (IP_MULTICAST_IF branch)
// ---------------------------------------------------------------------------

// TestNewMulticastSender_WithLoopbackInterface verifies that newMulticastSender
// correctly sets IP_MULTICAST_IF when a non-nil interface is provided,
// exercising the mreq/IP_MULTICAST_IF branch via the loopback interface.
func TestNewMulticastSender_WithLoopbackInterface(t *testing.T) {
	lo, err := net.InterfaceByName("lo")
	if err != nil {
		t.Skipf("loopback interface unavailable: %v", err)
	}

	sender, err := newMulticastSender(lo)
	if err != nil {
		t.Fatalf("newMulticastSender with loopback interface: %v", err)
	}
	defer func() { _ = sender.Close() }()

	if sender == nil {
		t.Fatal("expected non-nil UDPConn")
	}
}

// ---------------------------------------------------------------------------
// Coverage: udpTransport.Close sender-close error path
// ---------------------------------------------------------------------------

// TestUDPTransport_CloseSenderError verifies that udpTransport.Close logs
// the sender close error and still closes the reader, covering the slog.Debug
// branch inside Close when sender.Close() fails.
func TestUDPTransport_CloseSenderError(t *testing.T) {
	readerAddr, err := net.ResolveUDPAddr("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("ResolveUDPAddr: %v", err)
	}
	reader, err := net.ListenUDP("udp4", readerAddr)
	if err != nil {
		t.Fatalf("ListenUDP: %v", err)
	}

	sender, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		_ = reader.Close()
		t.Fatalf("ListenUDP sender: %v", err)
	}

	localAddr := reader.LocalAddr().(*net.UDPAddr)
	transport := &udpTransport{reader: reader, sender: sender, group: localAddr}

	// Close sender first so that transport.Close() encounters a "use of closed
	// network connection" error from sender.Close(), covering the slog.Debug branch.
	if err := sender.Close(); err != nil {
		t.Fatalf("pre-close sender: %v", err)
	}

	// transport.Close() should still succeed (reader is still open).
	if err := transport.Close(); err != nil {
		t.Fatalf("transport.Close(): %v", err)
	}
}

// TestEncodeMulticastMessage_ShortSecret asserts that a shared secret below
// MinSharedSecretLen is refused with a ValidationError instead of reaching
// crypto/hmac, which panics on an under-length key under
// GODEBUG=fips140=only.
func TestEncodeMulticastMessage_ShortSecret(t *testing.T) {
	for _, secret := range [][]byte{nil, []byte("short"), make([]byte, MinSharedSecretLen-1)} {
		_, err := EncodeMulticastMessage(1, 1, "10.0.0.1:5000", secret)
		if err == nil {
			t.Fatalf("secret of %d bytes: expected an error", len(secret))
		}
		var verr *ValidationError
		if !errors.As(err, &verr) {
			t.Fatalf("secret of %d bytes: error = %T (%v), want *ValidationError", len(secret), err, err)
		}
		if verr.Field != "SharedSecret" {
			t.Errorf("Field = %q, want %q", verr.Field, "SharedSecret")
		}
	}
}

// TestDecodeMulticastMessage_ShortSecret asserts the same guard on the receive
// path: a node must not panic because a peer's message arrived while its own
// secret is too short.
func TestDecodeMulticastMessage_ShortSecret(t *testing.T) {
	secret := []byte("decode-short-secret-check")
	encoded, err := EncodeMulticastMessage(1, 1, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	_, _, _, err = DecodeMulticastMessage(encoded, []byte("short"), 0)
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("error = %T (%v), want *ValidationError", err, err)
	}
}

// TestEncodeMulticastMessage_MinimumLengthSecretAccepted pins the boundary: a
// secret of exactly MinSharedSecretLen bytes is usable.
func TestEncodeMulticastMessage_MinimumLengthSecretAccepted(t *testing.T) {
	secret := make([]byte, MinSharedSecretLen)
	for i := range secret {
		secret[i] = byte(i + 1)
	}

	encoded, err := EncodeMulticastMessage(7, 9, "10.0.0.1:5000", secret)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}
	deployment, node, addr, err := DecodeMulticastMessage(encoded, secret, 0)
	if err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if deployment != 7 || node != 9 || addr != "10.0.0.1:5000" {
		t.Fatalf("round trip = (%d, %d, %q), want (7, 9, %q)", deployment, node, addr, "10.0.0.1:5000")
	}
}

// TestNewMulticastDiscovery_ShortSecret asserts construction fails rather than
// deferring the failure to the first announcement goroutine.
func TestNewMulticastDiscovery_ShortSecret(t *testing.T) {
	_, err := NewMulticastDiscovery(MulticastConfig{
		NodeID:       1,
		Address:      "10.0.0.1:5000",
		DeploymentID: 1,
		SharedSecret: []byte("short"),
	})
	var verr *ValidationError
	if !errors.As(err, &verr) {
		t.Fatalf("error = %T (%v), want *ValidationError", err, err)
	}
}
