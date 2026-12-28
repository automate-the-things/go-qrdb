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

package l4relay

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/fips140"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/stretchr/testify/require"
)

const (
	quicV1 = 0x00000001
	quicV2 = 0x6b3343cf
)

var testDCID = []byte{0x83, 0x94, 0xc8, 0xf0, 0x3e, 0x51, 0x57, 0x08}

// qvar encodes a QUIC variable-length integer in four or eight bytes.
func qvar(v uint64) []byte {
	if v < 1<<30 {
		return binary.BigEndian.AppendUint32(nil, uint32(v)|0x80000000)
	}
	return binary.BigEndian.AppendUint64(nil, v|0xc000000000000000)
}

func cryptoFrame(offset uint64, data []byte) []byte {
	return slices.Concat([]byte{frameCrypto}, qvar(offset), qvar(uint64(len(data))), data)
}

// initial describes a client Initial packet to seal.
type initial struct {
	version uint32
	dcid    []byte
	pn      int64
	pnLen   int
	payload []byte
	size    int // of the whole packet, reached with PADDING; 0 is a full datagram
}

// seal protects the packet as a client does.
func (p initial) seal(tb testing.TB) []byte {
	tb.Helper()
	if p.version == 0 {
		p.version = quicV1
	}
	if p.dcid == nil {
		p.dcid = testDCID
	}
	if p.pnLen == 0 {
		p.pnLen = 1
	}
	if p.size == 0 {
		p.size = minInitialDatagram
	}
	v := quicVersions[p.version]
	hdr := []byte{0xc0 | v.initialType<<4 | byte(p.pnLen-1)}
	hdr = binary.BigEndian.AppendUint32(hdr, p.version)
	hdr = slices.Concat(hdr, vec(1, p.dcid), vec(1, []byte{1, 2, 3}), qvar(5), []byte("token"))
	const tag = 16
	fixed := len(hdr) + 4 + p.pnLen + tag
	payload := slices.Concat(p.payload, make([]byte, max(0, p.size-fixed-len(p.payload))))
	hdr = append(hdr, qvar(uint64(p.pnLen+len(payload)+tag))...)
	pnOffset := len(hdr)
	hdr = append(hdr, binary.BigEndian.AppendUint64(nil, uint64(p.pn))[8-p.pnLen:]...)

	keys, key := testKeys(tb, v, p.dcid)
	nonce := binary.BigEndian.AppendUint64(make([]byte, 4), uint64(p.pn))
	for i := range nonce {
		nonce[i] ^= keys.iv[i]
	}
	var out []byte
	// FIPS mode refuses a caller's nonce when sealing.
	fips140.WithoutEnforcement(func() {
		block, err := aes.NewCipher(key)
		require.NoError(tb, err)
		aead, err := cipher.NewGCM(block)
		require.NoError(tb, err)
		out = aead.Seal(bytes.Clone(hdr), nonce, payload, hdr)
	})
	var mask [aes.BlockSize]byte
	keys.header.Encrypt(mask[:], out[pnOffset+4:pnOffset+4+headerSampleLen])
	out[0] ^= mask[0] & 0x0f
	for i := range p.pnLen {
		out[pnOffset+i] ^= mask[1+i]
	}
	return out
}

// testKeys returns the Initial keys of a connection and its packet key.
func testKeys(tb testing.TB, v quicVersion, dcid []byte) (*initialKeys, []byte) {
	tb.Helper()
	keys, err := deriveInitialKeys(v, dcid)
	require.NoError(tb, err)
	secret, err := initialSecret(v, dcid, clientInitial)
	require.NoError(tb, err)
	key, err := expandLabel(secret, v.labels+"key", 16)
	require.NoError(tb, err)
	return keys, key
}

func TestQUICInitialSNI_RecordedHandshakes(t *testing.T) {
	for file, want := range map[string]string{
		"quic-v1-go.hex":              recordedName,
		"quic-v2-go.hex":              recordedName,
		"quic-v1-go-two-initials.hex": recordedName,
		"quic-v2-go-two-initials.hex": recordedName,
		"quic-v1-openssl.hex":         recordedName,
		"quic-v1-rfc9001-a2.hex":      "example.com",
		"quic-v2-rfc9369-a2.hex":      "example.com",
	} {
		t.Run(file, func(t *testing.T) {
			datagrams := recording(t, file)
			name, err := InitialSNI(datagrams)
			require.NoError(t, err)
			require.Equal(t, want, name)
			require.Equal(t, recording(t, file), datagrams, "the datagrams changed")
		})
	}
}

func TestQUICInitialSNI_HelloAcrossTwoInitials(t *testing.T) {
	for _, file := range []string{"quic-v1-go-two-initials.hex", "quic-v2-go-two-initials.hex", "quic-v1-openssl.hex"} {
		t.Run(file, func(t *testing.T) {
			d := recording(t, file)
			require.Len(t, d, 2)
			_, err := InitialSNI(d[:1])
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			for title, order := range map[string][][]byte{
				"as sent":                   {d[0], d[1]},
				"reordered":                 {d[1], d[0]},
				"the first sent twice":      {d[0], d[0], d[1]},
				"noise before and between":  {make([]byte, 1200), d[0], []byte("x"), d[1]},
				"another client in between": {d[0], initial{payload: cryptoFrame(0, hello(sniExt("other")))}.seal(t), d[1]},
				"a damaged copy in between": {d[0], damaged(d[1]), d[1]},
			} {
				name, err := InitialSNI(order)
				require.NoError(t, err, title)
				require.Equal(t, recordedName, name, title)
			}
		})
	}

	msg := hello(sniExt(recordedName))
	t.Run("two packets in one datagram, beside 0-RTT", func(t *testing.T) {
		d := slices.Concat(
			initial{pn: 0, payload: cryptoFrame(20, msg[20:]), size: 300}.seal(t),
			zeroRTT(),
			initial{pn: 1, payload: cryptoFrame(0, msg[:20]), size: 900}.seal(t),
		)
		name, err := InitialSNI([][]byte{d})
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
	})
	t.Run("frames out of order, overlapping, among other frames", func(t *testing.T) {
		payload := slices.Concat(
			[]byte{framePing, framePadding},
			cryptoFrame(30, msg[30:]),
			[]byte{frameAck}, qvar(9), qvar(0), qvar(1), qvar(2), qvar(1), qvar(1),
			cryptoFrame(0, msg[:40]),
			[]byte{frameAckECN}, qvar(9), qvar(0), qvar(0), qvar(2), qvar(1), qvar(1), qvar(1),
		)
		name, err := InitialSNI([][]byte{initial{payload: payload}.seal(t)})
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
	})
	t.Run("packet numbers of every length", func(t *testing.T) {
		pn := int64(0xfffffe)
		first := initial{pn: pn, pnLen: 4, payload: cryptoFrame(0, msg[:20])}.seal(t)
		for n := 1; n <= 4; n++ {
			next := initial{pn: pn + 3, pnLen: n, payload: cryptoFrame(20, msg[20:])}.seal(t)
			name, err := InitialSNI([][]byte{first, next})
			require.NoError(t, err, "%d bytes", n)
			require.Equal(t, recordedName, name)
		}
	})
}

// damaged returns d with its last byte changed.
func damaged(d []byte) []byte {
	d = bytes.Clone(d)
	d[len(d)-1] ^= 1
	return d
}

// zeroRTT is a QUIC v1 0-RTT packet of the test connection.
func zeroRTT() []byte {
	return slices.Concat([]byte{0xd0, 0, 0, 0, 1}, vec(1, testDCID), vec(1), qvar(30), make([]byte, 30))
}

func TestQUICInitialSNI_AbsentAndMalformed(t *testing.T) {
	for title, d := range map[string][][]byte{
		"recorded without a name": recording(t, "quic-v1-openssl-no-sni.hex"),
		"sealed without a name":   {initial{version: quicV2, payload: cryptoFrame(0, hello())}.seal(t)},
	} {
		t.Run(title, func(t *testing.T) {
			name, err := InitialSNI(d)
			require.ErrorIs(t, err, ErrNoSNI)
			require.Empty(t, name)
		})
	}

	good := initial{payload: cryptoFrame(0, hello(sniExt(recordedName)))}.seal(t)
	pad := func(b ...[]byte) []byte { return append(slices.Concat(b...), make([]byte, minInitialDatagram)...) }
	with := func(at int, b byte) []byte {
		d := bytes.Clone(good)
		d[at] = b
		return d
	}
	sealed := func(payload ...[]byte) []byte { return initial{payload: slices.Concat(payload...)}.seal(t) }
	msg := hello(sniExt(recordedName))
	changed := bytes.Clone(msg)
	changed[10] ^= 1
	v1 := []byte{0, 0, 0, 1}
	broken := map[string][]byte{
		"a short datagram":                  good[:minInitialDatagram-1],
		"a short header packet":             with(0, 0x40),
		"version negotiation":               pad([]byte{0xc0, 0, 0, 0, 0}),
		"an unknown version":                with(4, 9),
		"a Retry packet":                    with(0, 0xf0),
		"a long destination id":             with(5, 21),
		"a long source id":                  pad([]byte{0xc0}, v1, vec(1, testDCID), []byte{21}),
		"a short destination id":            pad([]byte{0xc0}, v1, vec(1, testDCID[:7]), vec(1), []byte{0}),
		"a token past the end":              pad([]byte{0xc0}, v1, vec(1, testDCID), vec(1), qvar(1<<61)),
		"a length past the end":             pad([]byte{0xc0}, v1, vec(1, testDCID), vec(1), []byte{0}, qvar(5000)),
		"a packet too short to sample":      pad([]byte{0xc0}, v1, vec(1, testDCID), vec(1), []byte{0}, qvar(19)),
		"a damaged packet":                  damaged(good),
		"a damaged header":                  with(15, 0xff),
		"a frame an Initial may not carry":  sealed([]byte{0x08}),
		"a CONNECTION_CLOSE":                sealed([]byte{frameConnectionClose}),
		"a CRYPTO frame past the end":       sealed([]byte{frameCrypto}, qvar(0), qvar(5000)),
		"an ACK with too many ranges":       sealed([]byte{frameAck}, qvar(0), qvar(0), qvar(1<<61), qvar(0)),
		"CRYPTO data past the bound":        sealed(cryptoFrame(maxInitialHelloBytes, []byte{1})),
		"CRYPTO data at the highest offset": sealed(cryptoFrame(1<<62-1, []byte{1})),
		"CRYPTO data that changes":          sealed(cryptoFrame(0, msg[:20]), cryptoFrame(0, changed[:20])),
		"a ServerHello":                     sealed(cryptoFrame(0, message(2, helloPrefix()))),
		"a hello longer than the bound":     sealed(cryptoFrame(0, []byte{1, 0, 0x40, 0})),
		"two server_name extensions":        sealed(cryptoFrame(0, hello(sniExt("a"), sniExt("b")))),
	}
	for title, d := range broken {
		t.Run(title, func(t *testing.T) {
			name, err := InitialSNI([][]byte{d})
			requireMalformed(t, err)
			require.Empty(t, name)
		})
	}
	t.Run("no datagram", func(t *testing.T) {
		_, err := InitialSNI(nil)
		requireMalformed(t, err)
	})
	t.Run("a gap at the start", func(t *testing.T) {
		_, err := InitialSNI([][]byte{sealed(cryptoFrame(1, msg[1:]))})
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}

// A quic-go client connects to a socket that never answers, with the key
// shares it offers by default.
func TestQUICInitialSNI_LiveClient(t *testing.T) {
	for title, version := range map[string]quic.Version{"v1": quic.Version1, "v2": quic.Version2} {
		t.Run(title, func(t *testing.T) {
			conn, err := net.ListenPacket("udp", "127.0.0.1:0")
			require.NoError(t, err)
			defer conn.Close()
			ctx, cancel := context.WithCancel(t.Context())
			dialed := make(chan struct{})
			go func() {
				defer close(dialed)
				_, _ = quic.DialAddr(ctx, conn.LocalAddr().String(),
					&tls.Config{ServerName: recordedName, NextProtos: []string{"test"}},
					&quic.Config{Versions: []quic.Version{version}, HandshakeIdleTimeout: time.Minute})
			}()
			defer func() {
				cancel()
				<-dialed
			}()

			require.NoError(t, conn.SetReadDeadline(time.Now().Add(30*time.Second)))
			var datagrams [][]byte
			for {
				buf := make([]byte, 2048)
				n, _, err := conn.ReadFrom(buf)
				require.NoError(t, err)
				datagrams = append(datagrams, buf[:n])
				name, err := InitialSNI(datagrams)
				if errors.Is(err, io.ErrUnexpectedEOF) {
					continue
				}
				require.NoError(t, err)
				require.Equal(t, recordedName, name)
				return
			}
		})
	}
}

// The examples of RFC 9000, appendix A.3, and the edges of the window.
func TestDecodePacketNumber(t *testing.T) {
	for _, c := range []struct {
		largest, truncated int64
		bits               int
		want               int64
	}{
		{0xa82f30ea, 0x9b32, 16, 0xa82f9b32},
		{-1, 0, 8, 0},
		{-1, 0xff, 8, 0xff},
		{0xff, 0x00, 8, 0x100},
		{0x100, 0xff, 8, 0xff},
		{0x1ff, 0xfe, 8, 0x1fe},
	} {
		require.Equal(t, c.want, decodePacketNumber(c.largest, c.truncated, c.bits), "%+v", c)
	}
}

// FuzzQUICInitialSNI feeds InitialSNI a raw datagram, and frames sealed in a
// packet that opens: a fuzzer cannot make one itself.
func FuzzQUICInitialSNI(f *testing.F) {
	msg := hello(sniExt(recordedName))
	f.Add(recording(f, "quic-v1-rfc9001-a2.hex")[0], cryptoFrame(0, msg))
	f.Add(recording(f, "quic-v2-rfc9369-a2.hex")[0], slices.Concat(cryptoFrame(9, msg[9:]), cryptoFrame(0, msg[:12])))
	f.Add(recording(f, "quic-v1-go.hex")[0], []byte{frameAck, 1, 0, 1, 0, 0, 0, framePing, frameCrypto, 0, 1, 1})
	f.Fuzz(func(t *testing.T, raw, payload []byte) {
		sealed := initial{payload: payload}.seal(t)
		for _, datagrams := range [][][]byte{{raw}, {sealed}, {raw, sealed}} {
			before := bytes.Clone(raw)
			name, err := InitialSNI(datagrams)
			if (err == nil) != (name != "") {
				t.Fatalf("name %q with error %v", name, err)
			}
			if !bytes.Equal(before, raw) {
				t.Fatal("the datagram changed")
			}
			var m *MalformedHelloError
			if err != nil && !errors.Is(err, ErrNoSNI) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.As(err, &m) {
				t.Fatalf("an untyped error: %v", err)
			}
		}
	})
}
