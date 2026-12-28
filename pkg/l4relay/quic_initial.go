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
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	// maxInitialHelloBytes bounds the CRYPTO data InitialSNI joins. It is the
	// bound quic-go sets, so a longer hello would be refused by the serving
	// node too.
	maxInitialHelloBytes = 16 << 10

	// minInitialDatagram is the size below which a server discards a datagram
	// that carries an Initial packet (RFC 9000, section 14.1).
	minInitialDatagram = 1200

	// The connection id lengths of a client's Initial (RFC 9000, sections 7.2
	// and 17.2).
	minInitialDestinationID = 8
	maxConnectionID         = 20

	maxPacketNumberLen = 4
	headerSampleLen    = 16
	aeadNonceLen       = 12
)

// The frame types an Initial packet may carry (RFC 9000, section 12.4).
const (
	framePadding         = 0x00
	framePing            = 0x01
	frameAck             = 0x02
	frameAckECN          = 0x03
	frameCrypto          = 0x06
	frameConnectionClose = 0x1c
)

// quicVersion is what differs between the QUIC versions in reading an Initial.
type quicVersion struct {
	salt        []byte // the Initial salt
	labels      string // the prefix of the packet protection labels
	initialType byte   // the long header type bits of an Initial packet
	retryType   byte   // the same bits of a Retry packet, which has no length
}

// quicVersions holds QUIC v1 (RFC 9001, section 5.2; RFC 9000, section 17.2)
// and QUIC v2 (RFC 9369, section 3).
var quicVersions = map[uint32]quicVersion{
	0x00000001: {
		salt: []byte{
			0x38, 0x76, 0x2c, 0xf7, 0xf5, 0x59, 0x34, 0xb3, 0x4d, 0x17,
			0x9a, 0xe6, 0xa4, 0xc8, 0x0c, 0xad, 0xcc, 0xbb, 0x7f, 0x0a,
		},
		labels: "quic ", initialType: 0, retryType: 3,
	},
	0x6b3343cf: {
		salt: []byte{
			0x0d, 0xed, 0xe3, 0xde, 0xf7, 0x00, 0xa6, 0xdb, 0x81, 0x93,
			0x81, 0xbe, 0x6e, 0x26, 0x9d, 0xcb, 0xf9, 0xbd, 0x2e, 0xd9,
		},
		labels: "quicv2 ", initialType: 1, retryType: 0,
	},
}

// InitialSNI returns the server name, in lower case, in the ClientHello that
// the first datagrams of a QUIC connection carry. datagrams holds the UDP
// payloads one client sent before any answer, in the order they arrived.
//
// A hello may span datagrams. While the datagrams hold only a part of it,
// InitialSNI returns an error that wraps io.ErrUnexpectedEOF: the caller asks
// again with the next datagram added.
//
// It returns ErrNoSNI when the whole hello names no server, and a
// *MalformedHelloError when the hello is broken or longer than a bound, or
// when no datagram holds an Initial packet of QUIC version 1 or 2 that opens.
// The first packet that opens fixes the connection: as a server does,
// InitialSNI discards a packet that does not open and one of another
// connection. It does not change datagrams.
func InitialSNI(datagrams [][]byte) (name string, err error) {
	var a initialAssembler
	for _, d := range datagrams {
		if name, whole, err := a.add(d); whole || err != nil {
			return name, err
		}
	}
	if a.keys == nil {
		if a.discarded == nil {
			a.discarded = malformed("no datagram")
		}
		return "", a.discarded
	}
	return "", fmt.Errorf("l4relay: the QUIC ClientHello is not whole: %w", io.ErrUnexpectedEOF)
}

// initialAssembler joins the CRYPTO frames of one client's Initial packets.
type initialAssembler struct {
	keys      *initialKeys // of the connection; nil until a packet opened
	version   uint32
	dcid      []byte
	largest   int64 // the largest packet number opened
	discarded error // why the last packet was discarded

	data []byte // the CRYPTO stream, with zeros where nothing arrived
	have []bool // which bytes of data arrived
}

// add reads one more datagram. Once the hello is whole it returns the server
// name, or ErrNoSNI.
func (a *initialAssembler) add(d []byte) (name string, whole bool, err error) {
	if err := a.datagram(d); err != nil {
		return "", false, err
	}
	body, whole, err := helloBody(a.contiguous(), maxInitialHelloBytes)
	if err != nil || !whole {
		return "", false, err
	}
	name, err = serverName(body)
	return name, true, err
}

// contiguous returns the start of the CRYPTO stream, up to the first gap.
func (a *initialAssembler) contiguous() []byte {
	for i, ok := range a.have {
		if !ok {
			return a.data[:i]
		}
	}
	return a.data
}

// datagram reads the packets coalesced in d (RFC 9000, section 12.2). It
// fails only on the content of a packet that opened.
func (a *initialAssembler) datagram(d []byte) error {
	if len(d) < minInitialDatagram {
		a.discarded = malformed("a datagram of %d bytes", len(d))
		return nil
	}
	for len(d) > 0 {
		p, rest, err := parseLongHeader(d)
		if err != nil {
			a.discarded = err
			return nil
		}
		d = rest
		if !p.initial {
			continue // 0-RTT, sent beside the Initial
		}
		payload, err := a.open(p)
		if err != nil {
			a.discarded = err
			continue
		}
		if err := a.frames(payload); err != nil {
			return err
		}
	}
	return nil
}

// longPacket is one long-header packet, still protected.
type longPacket struct {
	initial  bool
	version  uint32
	dcid     []byte
	raw      []byte // the packet from its first byte to its last
	pnOffset int    // where in raw the packet number starts
}

// parseLongHeader splits the first packet off d (RFC 9000, section 17.2).
func parseLongHeader(d []byte) (p longPacket, rest []byte, err error) {
	c := cursor{b: d}
	first := byte(c.uint(1))
	if first&0xc0 != 0xc0 {
		return p, nil, malformed("not a QUIC long header packet")
	}
	if v := c.take(4); v != nil {
		p.version = binary.BigEndian.Uint32(v)
	}
	v, ok := quicVersions[p.version]
	if c.failed || !ok {
		return p, nil, malformed("QUIC version %#08x", p.version)
	}
	p.dcid = c.vector(1)
	scid := c.vector(1)
	if c.failed || len(p.dcid) > maxConnectionID || len(scid) > maxConnectionID {
		return p, nil, malformed("a broken QUIC connection id")
	}
	typ := first >> 4 & 3
	if typ == v.retryType {
		return p, nil, malformed("a QUIC Retry packet from a client")
	}
	p.initial = typ == v.initialType
	if p.initial {
		if len(p.dcid) < minInitialDestinationID {
			return p, nil, malformed("a destination connection id of %d bytes", len(p.dcid))
		}
		c.skip(c.varint()) // the token
	}
	n := c.varint()
	p.pnOffset = len(d) - len(c.b)
	c.skip(n)
	if c.failed {
		return p, nil, malformed("a truncated QUIC packet")
	}
	p.raw = d[:len(d)-len(c.b)]
	return p, c.b, nil
}

// open removes the protection of an Initial packet and returns its frames.
func (a *initialAssembler) open(p longPacket) ([]byte, error) {
	keys := a.keys
	if keys == nil {
		var err error
		if keys, err = deriveInitialKeys(quicVersions[p.version], p.dcid); err != nil {
			return nil, err
		}
		a.largest = -1
	} else if p.version != a.version || !bytes.Equal(p.dcid, a.dcid) {
		return nil, malformed("a QUIC packet of another connection")
	}
	payload, pn, err := keys.open(p, a.largest)
	if err != nil {
		return nil, err
	}
	a.keys, a.version, a.dcid = keys, p.version, p.dcid
	a.largest = max(a.largest, pn)
	return payload, nil
}

// frames takes the CRYPTO frames out of an opened Initial packet.
func (a *initialAssembler) frames(payload []byte) error {
	c := cursor{b: payload}
	for len(c.b) > 0 {
		switch typ := c.varint(); typ {
		case framePadding, framePing:
		case frameAck, frameAckECN:
			c.varint() // largest acknowledged
			c.varint() // delay
			ranges := c.varint()
			c.varint() // first range
			for ; ranges > 0 && !c.failed; ranges-- {
				c.varint() // gap
				c.varint() // range
			}
			if typ == frameAckECN {
				for range 3 { // the ECN counts
					c.varint()
				}
			}
		case frameCrypto:
			offset := c.varint()
			data := c.bytes(c.varint())
			if !c.failed {
				if err := a.crypto(offset, data); err != nil {
					return err
				}
			}
		case frameConnectionClose:
			return malformed("the client closed the QUIC connection")
		default:
			return malformed("QUIC frame type %#x in an Initial packet", typ)
		}
	}
	if c.failed {
		return malformed("a broken QUIC frame")
	}
	return nil
}

// crypto stores data at offset in the CRYPTO stream. Bytes sent twice must be
// the same both times (RFC 9000, section 2.2): with two versions of a byte the
// relaying and the serving node could read two different names.
func (a *initialAssembler) crypto(offset uint64, data []byte) error {
	if offset+uint64(len(data)) > maxInitialHelloBytes {
		return malformed("longer than %d bytes", maxInitialHelloBytes)
	}
	start, end := int(offset), int(offset)+len(data)
	if grow := end - len(a.data); grow > 0 {
		a.data = append(a.data, make([]byte, grow)...)
		a.have = append(a.have, make([]bool, grow)...)
	}
	for i, b := range data {
		if a.have[start+i] && a.data[start+i] != b {
			return malformed("QUIC CRYPTO data that changes")
		}
		a.data[start+i], a.have[start+i] = b, true
	}
	return nil
}

// initialKeys protect a client's Initial packets. They follow from the
// connection id in the packet, so anyone who sees the packet has them.
type initialKeys struct {
	header cipher.Block
	aead   cipher.AEAD
	iv     []byte
}

// The two directions of the Initial keys (RFC 9001, section 5.2).
const (
	clientInitial = "client in"
	serverInitial = "server in"
)

// initialSecret derives the secret of one direction's Initial keys from the
// destination connection id of the client's first packet (RFC 9001, section
// 5.2).
func initialSecret(v quicVersion, dcid []byte, direction string) ([]byte, error) {
	// HKDF-Extract (RFC 5869, section 2.2) in its own terms: hkdf.Extract
	// refuses so short an input in FIPS mode, where it takes it for a secret.
	extract := hmac.New(sha256.New, v.salt)
	extract.Write(dcid)
	return expandLabel(extract.Sum(nil), direction, sha256.Size)
}

// deriveInitialKeys derives the client's Initial keys.
func deriveInitialKeys(v quicVersion, dcid []byte) (*initialKeys, error) {
	key, iv, hp, err := initialKeyBytes(v, dcid, clientInitial)
	if err != nil {
		return nil, err
	}
	return newInitialKeys(key, iv, hp)
}

// initialKeyBytes derives the packet protection key, its nonce and the header
// protection key of one direction.
func initialKeyBytes(v quicVersion, dcid []byte, direction string) (key, iv, hp []byte, err error) {
	secret, err := initialSecret(v, dcid, direction)
	if err != nil {
		return nil, nil, nil, err
	}
	if key, err = expandLabel(secret, v.labels+"key", 16); err != nil {
		return nil, nil, nil, err
	}
	if iv, err = expandLabel(secret, v.labels+"iv", aeadNonceLen); err != nil {
		return nil, nil, nil, err
	}
	if hp, err = expandLabel(secret, v.labels+"hp", 16); err != nil {
		return nil, nil, nil, err
	}
	return key, iv, hp, nil
}

func newInitialKeys(key, iv, hp []byte) (*initialKeys, error) {
	header, err := aes.NewCipher(hp)
	if err != nil {
		return nil, fmt.Errorf("l4relay: QUIC header protection: %w", err)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("l4relay: QUIC packet protection: %w", err)
	}
	// This AEAD takes the nonce from the front of the ciphertext. Nothing is
	// sealed with it here, and unlike cipher.NewGCM it opens in FIPS mode.
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, fmt.Errorf("l4relay: QUIC packet protection: %w", err)
	}
	return &initialKeys{header: header, aead: aead, iv: iv}, nil
}

// expandLabel is HKDF-Expand-Label with an empty context (RFC 8446, 7.1).
func expandLabel(secret []byte, label string, n int) ([]byte, error) {
	label = "tls13 " + label
	info := make([]byte, 0, 4+len(label))
	info = binary.BigEndian.AppendUint16(info, uint16(n))
	info = append(info, byte(len(label)))
	info = append(info, label...)
	info = append(info, 0)
	out, err := hkdf.Expand(sha256.New, secret, string(info), n)
	if err != nil {
		return nil, fmt.Errorf("l4relay: derive the QUIC Initial keys: %w", err)
	}
	return out, nil
}

// open removes header protection (RFC 9001, section 5.4) and packet
// protection (section 5.3) from p, working on copies.
func (k *initialKeys) open(p longPacket, largest int64) (payload []byte, pn int64, err error) {
	sampleAt := p.pnOffset + maxPacketNumberLen
	if len(p.raw) < sampleAt+headerSampleLen {
		return nil, 0, malformed("a truncated QUIC packet")
	}
	var mask [aes.BlockSize]byte
	k.header.Encrypt(mask[:], p.raw[sampleAt:sampleAt+headerSampleLen])

	header := bytes.Clone(p.raw[:sampleAt])
	header[0] ^= mask[0] & 0x0f
	pnLen := int(header[0]&3) + 1
	header = header[:p.pnOffset+pnLen]
	truncated := int64(0)
	for i := range pnLen {
		header[p.pnOffset+i] ^= mask[1+i]
		truncated = truncated<<8 | int64(header[p.pnOffset+i])
	}
	pn = decodePacketNumber(largest, truncated, 8*pnLen)

	sealed := make([]byte, aeadNonceLen, aeadNonceLen+len(p.raw)-len(header))
	binary.BigEndian.PutUint64(sealed[aeadNonceLen-8:], uint64(pn))
	for i := range k.iv {
		sealed[i] ^= k.iv[i]
	}
	sealed = append(sealed, p.raw[len(header):]...)
	payload, err = k.aead.Open(nil, nil, sealed, header)
	if err != nil {
		return nil, 0, malformed("a QUIC Initial packet that does not open")
	}
	return payload, pn, nil
}

// decodePacketNumber restores a packet number from its low bits and the
// largest one seen, -1 for none (RFC 9000, appendix A.3).
func decodePacketNumber(largest, truncated int64, bits int) int64 {
	expected := largest + 1
	window := int64(1) << bits
	candidate := expected&^(window-1) | truncated
	switch {
	case candidate <= expected-window/2 && candidate < 1<<62-window:
		return candidate + window
	case candidate > expected+window/2 && candidate >= window:
		return candidate - window
	}
	return candidate
}

// varint returns the next variable-length integer (RFC 9000, section 16).
func (c *cursor) varint() uint64 {
	first := c.take(1)
	if first == nil {
		return 0
	}
	v := uint64(first[0] & 0x3f)
	for _, b := range c.take(1<<(first[0]>>6) - 1) {
		v = v<<8 | uint64(b)
	}
	return v
}

// bytes returns the next n bytes, for an n the peer chose.
func (c *cursor) bytes(n uint64) []byte {
	if n > uint64(len(c.b)) {
		c.failed, c.b = true, nil
		return nil
	}
	return c.take(int(n))
}

// skip passes over the next n bytes, for an n the peer chose.
func (c *cursor) skip(n uint64) { c.bytes(n) }
