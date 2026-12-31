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

// Package algparams holds the algorithm header of stored data and the registry
// that builds a primitive from it (SPEC row at-rest-algorithm-parameters).
//
// A construction that protects stored data writes a Header in front of what it
// stores, the default algorithms included, and picks its primitive from the
// header it reads back. A record without a header is refused; no algorithm is
// ever assumed or tried.
//
// Parse authenticates nothing. The construction does: it puts the header's
// bytes in the associated data of its AEAD, or in the input of its MAC or
// derivation, so a changed header does not open.
package algparams

import (
	"encoding/binary"
	"strconv"
)

const (
	// headerVersion is the first byte of every header. A change of the layout
	// below takes a new value.
	headerVersion = 1

	// kdfParamsSize is the size of the parameters of the KDFs registered today:
	// the output length alone.
	kdfParamsSize = 4
)

// Header names the algorithms one construction protects its data with, and
// their parameters. A field is empty where the construction has no such
// algorithm; at least one is set.
type Header struct {
	// AEAD, KDF and MAC are identifiers of the registry, for example AES256GCM.
	AEAD string
	KDF  string
	MAC  string
	// KDFOutputLength is the number of bytes KDF derives; 0 without a KDF.
	KDFOutputLength uint32
}

// MarshalBinary returns the header's stored form. It refuses a header Parse
// would refuse. The layout, integers big-endian:
//
//	version (1) | n (1) | AEAD (n) | n (1) | KDF (n) | n (1) | MAC (n) | n (2) | parameters (n)
//
// The parameters are those of the KDF: its output length (4). Without a KDF
// there are none.
func (h Header) MarshalBinary() ([]byte, error) {
	if err := h.validate(); err != nil {
		return nil, err
	}
	out := []byte{headerVersion}
	for _, name := range []string{h.AEAD, h.KDF, h.MAC} {
		// A valid name is one of the registry's, far below 256 bytes.
		out = append(out, byte(len(name)))
		out = append(out, name...)
	}
	if h.KDF == "" {
		return binary.BigEndian.AppendUint16(out, 0), nil
	}
	out = binary.BigEndian.AppendUint16(out, kdfParamsSize)
	return binary.BigEndian.AppendUint32(out, h.KDFOutputLength), nil
}

// Parse reads the header record starts with and returns it with the bytes
// that follow it. A header has one stored form only: MarshalBinary of the
// result gives back the bytes read.
//
// It returns *MissingHeaderError when record does not start with a header,
// *MalformedHeaderError when the header is cut short or contradicts itself,
// and *UnsupportedAlgorithmError when it names an algorithm this build does not
// have or does not allow.
func Parse(record []byte) (Header, []byte, error) {
	if len(record) == 0 || record[0] != headerVersion {
		return Header{}, nil, &MissingHeaderError{}
	}
	var h Header
	rest := record[1:]
	for _, f := range []struct {
		use  string
		name *string
	}{{useAEAD, &h.AEAD}, {useKDF, &h.KDF}, {useMAC, &h.MAC}} {
		if len(rest) < 1 || len(rest)-1 < int(rest[0]) {
			return Header{}, nil, &MalformedHeaderError{Reason: "cut short in the " + f.use + " identifier"}
		}
		end := 1 + int(rest[0])
		*f.name = string(rest[1:end])
		rest = rest[end:]
	}
	if len(rest) < 2 || len(rest)-2 < int(binary.BigEndian.Uint16(rest)) {
		return Header{}, nil, &MalformedHeaderError{Reason: "cut short in the parameters"}
	}
	end := 2 + int(binary.BigEndian.Uint16(rest))
	params := rest[2:end]
	rest = rest[end:]

	// The names come first: the size of the parameters is the KDF's to say.
	if err := h.validateNames(); err != nil {
		return Header{}, nil, err
	}
	want := 0
	if h.KDF != "" {
		want = kdfParamsSize
	}
	if len(params) != want {
		return Header{}, nil, &MalformedHeaderError{
			Reason: strconv.Itoa(len(params)) + " bytes of parameters, want " + strconv.Itoa(want),
		}
	}
	if h.KDF != "" {
		h.KDFOutputLength = binary.BigEndian.Uint32(params)
	}
	if err := h.validate(); err != nil {
		return Header{}, nil, err
	}
	return h, rest, nil
}

// validate reports why h cannot be stored or read.
func (h Header) validate() error {
	if err := h.validateNames(); err != nil {
		return err
	}
	if h.KDF == "" {
		if h.KDFOutputLength != 0 {
			return &MalformedHeaderError{Reason: "an output length without a KDF"}
		}
		return nil
	}
	_, err := h.checkedKDF()
	return err
}

// validateNames checks that h names at least one algorithm and that the build
// has and allows each it names.
func (h Header) validateNames() error {
	if h.AEAD == "" && h.KDF == "" && h.MAC == "" {
		return &MalformedHeaderError{Reason: "it names no algorithm"}
	}
	if h.AEAD != "" {
		if _, err := lookup(aeads, useAEAD, h.AEAD); err != nil {
			return err
		}
	}
	if h.KDF != "" {
		if _, err := lookup(kdfs, useKDF, h.KDF); err != nil {
			return err
		}
	}
	if h.MAC != "" {
		if _, err := lookup(macs, useMAC, h.MAC); err != nil {
			return err
		}
	}
	return nil
}

// checkedKDF returns the KDF h names, once it is known to give the output
// length h asks for.
func (h Header) checkedKDF() (kdfPrimitive, error) {
	kdf, err := lookup(kdfs, useKDF, h.KDF)
	if err != nil {
		return kdfPrimitive{}, err
	}
	if h.KDFOutputLength == 0 || h.KDFOutputLength > kdf.maxOutput {
		return kdfPrimitive{}, &MalformedHeaderError{
			Reason: h.KDF + " cannot derive " + strconv.FormatUint(uint64(h.KDFOutputLength), 10) + " bytes",
		}
	}
	return kdf, nil
}
