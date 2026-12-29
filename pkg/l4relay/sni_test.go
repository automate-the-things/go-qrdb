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
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

// recordedName is the server name in every recording but the RFC packets.
const recordedName = "acme.tenants.example"

// recording returns the lines of a file in testdata, decoded.
func recording(tb testing.TB, file string) [][]byte {
	tb.Helper()
	text, err := os.ReadFile(filepath.Join("testdata", file))
	require.NoError(tb, err)
	var lines [][]byte
	for line := range strings.Lines(string(text)) {
		b, err := hex.DecodeString(strings.TrimSpace(line))
		require.NoError(tb, err)
		lines = append(lines, b)
	}
	require.NotEmpty(tb, lines)
	return lines
}

// vec prefixes the joined parts with their length in size bytes.
func vec(size int, parts ...[]byte) []byte {
	b := slices.Concat(parts...)
	return append(binary.BigEndian.AppendUint32(nil, uint32(len(b)))[4-size:], b...)
}

func u16(v int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }

func ext(typ int, data []byte) []byte { return slices.Concat(u16(typ), vec(2, data)) }

func sniEntry(typ byte, name string) []byte { return append([]byte{typ}, vec(2, []byte(name))...) }

// sniExt is a server_name extension with one host_name.
func sniExt(name string) []byte { return ext(0, vec(2, sniEntry(0, name))) }

// helloPrefix is a ClientHello body up to its extensions.
func helloPrefix() []byte {
	return slices.Concat(u16(0x0303), make([]byte, 32), vec(1, make([]byte, 32)), vec(2, u16(0x1301)), vec(1, []byte{0}))
}

// message wraps a body as a handshake message.
func message(typ byte, body []byte) []byte { return append([]byte{typ}, vec(3, body)...) }

// hello is a ClientHello message with the given extensions.
func hello(exts ...[]byte) []byte { return message(1, append(helloPrefix(), vec(2, exts...)...)) }

// record is one TLS record.
func record(typ byte, payload []byte) []byte {
	return slices.Concat([]byte{typ}, u16(0x0301), vec(2, payload))
}

// records splits a handshake message over records of size bytes each.
func records(msg []byte, size int) []byte {
	var out []byte
	for part := range slices.Chunk(msg, size) {
		out = append(out, record(22, part)...)
	}
	return out
}

func requireMalformed(t *testing.T, err error) {
	t.Helper()
	var m *MalformedHelloError
	require.ErrorAs(t, err, &m)
	require.NotEmpty(t, m.Reason)
	require.Contains(t, err.Error(), m.Reason)
}

func TestClientHelloSNI_RecordedHandshakes(t *testing.T) {
	for _, file := range []string{
		"tls-openssl.hex", "tls-openssl-tls12.hex", "tls-openssl-fragmented.hex", "tls-curl.hex", "tls-go.hex",
	} {
		t.Run(file, func(t *testing.T) {
			raw := recording(t, file)[0]
			name, read, err := ClientHelloSNI(bytes.NewReader(raw))
			require.NoError(t, err)
			require.Equal(t, recordedName, name)
			require.Equal(t, raw, read)
		})
	}
}

func TestClientHelloSNI_SplitAcrossReadsAndRecords(t *testing.T) {
	t.Run("one byte per read", func(t *testing.T) {
		raw := recording(t, "tls-openssl.hex")[0]
		name, read, err := ClientHelloSNI(iotest.OneByteReader(bytes.NewReader(raw)))
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
		require.Equal(t, raw, read)
	})
	t.Run("last read returns io.EOF with its data", func(t *testing.T) {
		raw := recording(t, "tls-openssl.hex")[0]
		name, _, err := ClientHelloSNI(iotest.DataErrReader(bytes.NewReader(raw)))
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
	})
	msg := hello(sniExt(recordedName))
	for _, size := range []int{1, 3, 4, 5, 50, len(msg) - 1, len(msg)} {
		raw := records(msg, size)
		name, read, err := ClientHelloSNI(iotest.HalfReader(bytes.NewReader(raw)))
		require.NoError(t, err, "records of %d bytes", size)
		require.Equal(t, recordedName, name)
		require.Equal(t, raw, read)
	}
}

func TestClientHelloSNI_AbsentAndMalformed(t *testing.T) {
	absent := map[string][]byte{
		"recorded without a name":     recording(t, "tls-openssl-no-sni.hex")[0],
		"no extension block":          record(22, message(1, helloPrefix())),
		"no server_name extension":    record(22, hello(ext(16, nil))),
		"only a name of another type": record(22, hello(ext(0, vec(2, sniEntry(7, "x"))))),
	}
	for title, raw := range absent {
		t.Run(title, func(t *testing.T) {
			name, read, err := ClientHelloSNI(bytes.NewReader(raw))
			require.ErrorIs(t, err, ErrNoSNI)
			require.Empty(t, name)
			require.Equal(t, raw, read)
		})
	}

	body := func(b ...[]byte) []byte { return record(22, message(1, slices.Concat(b...))) }
	fields := func(sessionID, suites, compression int) []byte {
		return body(make([]byte, 34), vec(1, make([]byte, sessionID)), vec(2, make([]byte, suites)), vec(1, make([]byte, compression)))
	}
	broken := map[string][]byte{
		"another protocol":              []byte("GET / HTTP/1.1\r\n\r\n"),
		"an alert record":               record(21, []byte{2, 40}),
		"SSL 2 record version":          {22, 2, 0, 0, 4, 1, 0, 0, 0},
		"an empty record":               record(22, nil),
		"an oversized record":           {22, 3, 1, 0x40, 0x01},
		"a ServerHello":                 record(22, message(2, helloPrefix())),
		"a truncated random":            body(make([]byte, 20)),
		"a long session id":             fields(33, 2, 1),
		"no cipher suite":               fields(0, 0, 1),
		"half a cipher suite":           fields(0, 3, 1),
		"no compression method":         fields(0, 2, 0),
		"a short extension block":       body(helloPrefix(), u16(9), ext(16, nil)),
		"bytes after the extensions":    body(helloPrefix(), vec(2, sniExt("a")), []byte{0}),
		"a truncated extension":         body(helloPrefix(), vec(2, u16(16), u16(4), []byte{1})),
		"half an extension header":      body(helloPrefix(), vec(2, []byte{0})),
		"two server_name extensions":    record(22, hello(sniExt("a"), sniExt("b"))),
		"an empty server_name":          record(22, hello(ext(0, nil))),
		"an empty name list":            record(22, hello(ext(0, vec(2)))),
		"bytes after the name list":     record(22, hello(ext(0, append(vec(2, sniEntry(0, "a")), 0)))),
		"an empty host name":            record(22, hello(sniExt(""))),
		"a truncated name entry":        record(22, hello(ext(0, vec(2, []byte{0, 0, 9, 'a'})))),
		"two host names":                record(22, hello(ext(0, vec(2, sniEntry(0, "a"), sniEntry(0, "b"))))),
		"a host name that is too long":  record(22, hello(sniExt(strings.Repeat("a", 256)))),
		"a control byte in the name":    record(22, hello(sniExt("a\nb"))),
		"a name that is not ASCII":      record(22, hello(sniExt("b\xc3\xbccher.example"))),
		"a name with a trailing dot":    record(22, hello(sniExt("acme.example."))),
		"a name that is a dot":          record(22, hello(sniExt("."))),
		"a message longer than a hello": record(22, []byte{1, 0xff, 0xff, 0xff}),
	}
	for title, raw := range broken {
		t.Run(title, func(t *testing.T) {
			name, read, err := ClientHelloSNI(bytes.NewReader(raw))
			requireMalformed(t, err)
			require.NotErrorIs(t, err, ErrNoSNI)
			require.Empty(t, name)
			require.Equal(t, raw[:len(read)], read)
		})
	}

	t.Run("the name is lower case", func(t *testing.T) {
		name, _, err := ClientHelloSNI(bytes.NewReader(record(22, hello(sniExt("Acme.Tenants.EXAMPLE")))))
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
	})

	whole := recording(t, "tls-openssl-fragmented.hex")[0]
	for _, n := range []int{0, 1, 4, 5, 300, 517, len(whole) - 1} {
		_, read, err := ClientHelloSNI(bytes.NewReader(whole[:n]))
		want := io.ErrUnexpectedEOF
		if n == 0 {
			want = io.EOF
		}
		require.ErrorIs(t, err, want, "cut after %d bytes", n)
		require.Equal(t, whole[:n], append([]byte{}, read...))
	}
}

// The caller replays read and then the rest of the connection, so nothing may
// be lost, changed or taken early.
func TestClientHelloSNI_ReplayIsByteExact(t *testing.T) {
	early := append(bytes.Repeat([]byte{0x17}, 300), "early data"...)
	for title, first := range map[string][]byte{
		"a name":       recording(t, "tls-openssl-fragmented.hex")[0],
		"no name":      recording(t, "tls-openssl-no-sni.hex")[0],
		"another type": record(22, message(2, helloPrefix())),
		"no TLS":       []byte("SSH-2.0-client\r\n"),
	} {
		t.Run(title, func(t *testing.T) {
			sent := slices.Concat(first, early)
			r := bytes.NewReader(sent)
			_, read, _ := ClientHelloSNI(r)
			require.LessOrEqual(t, len(read), len(first), "read past the hello")
			rest, err := io.ReadAll(r)
			require.NoError(t, err)
			require.Equal(t, sent, slices.Concat(read, rest))
		})
	}

	// crypto/tls, as the serving node, parses the replayed hello of a live client.
	t.Run("a server reads the same name from the replay", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		go func() { _ = tls.Client(client, &tls.Config{ServerName: recordedName}).Handshake() }()
		name, read, err := ClientHelloSNI(server)
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
		require.Equal(t, name, goServerName(read))
	})
}

func TestClientHelloSNI_BoundedBytesAndTime(t *testing.T) {
	t.Run("a message longer than the bound is refused from its header", func(t *testing.T) {
		n := maxHelloBytes - handshakeHeaderLen + 1
		raw := slices.Concat([]byte{22, 3, 1}, u16(maxRecordPayload), []byte{1, byte(n >> 16), byte(n >> 8), byte(n)}, make([]byte, 2*maxHelloBytes))
		_, read, err := ClientHelloSNI(bytes.NewReader(raw))
		requireMalformed(t, err)
		require.Len(t, read, recordHeaderLen+maxRecordPayload)
	})
	t.Run("a hello in tiny records stops at the bound", func(t *testing.T) {
		raw := records(hello(ext(21, make([]byte, 60000)), sniExt(recordedName)), 1)
		require.Greater(t, len(raw), maxHelloBytes)
		_, read, err := ClientHelloSNI(bytes.NewReader(raw))
		requireMalformed(t, err)
		require.LessOrEqual(t, len(read), maxHelloBytes)
		require.Equal(t, raw[:len(read)], read)
	})
	t.Run("a long hello within the bound is read", func(t *testing.T) {
		raw := records(hello(ext(21, make([]byte, 60000)), sniExt(recordedName)), maxRecordPayload)
		name, _, err := ClientHelloSNI(bytes.NewReader(raw))
		require.NoError(t, err)
		require.Equal(t, recordedName, name)
	})

	whole := recording(t, "tls-openssl.hex")[0]
	t.Run("a stalled connection is cut off", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			defer server.Close()
			go func() { _, _ = client.Write(whole[:100]) }()
			start := time.Now()
			_, read, err := ClientHelloSNI(server)
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, helloTimeout, time.Since(start))
			require.Equal(t, whole[:100], read)

			// The deadline does not outlive the call.
			go func() {
				time.Sleep(helloTimeout)
				_, _ = client.Write(whole[100:101])
			}()
			_, err = server.Read(make([]byte, 1))
			require.NoError(t, err)
		})
	})
	t.Run("progress does not extend the time", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			client, server := net.Pipe()
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				for i := range whole {
					time.Sleep(900 * time.Millisecond)
					if _, err := client.Write(whole[i : i+1]); err != nil {
						return
					}
				}
			}()
			start := time.Now()
			_, _, err := ClientHelloSNI(server)
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, helloTimeout, time.Since(start))
			require.NoError(t, server.Close())
			<-stopped
		})
	})
	t.Run("a reader without a deadline is checked between reads", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			_, read, err := ClientHelloSNI(slowReader{iotest.OneByteReader(bytes.NewReader(whole))})
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Equal(t, whole[:len(read)], read)
			require.Len(t, read, int(helloTimeout/time.Second))
		})
	})
	t.Run("a deadline that cannot be set or cleared is an error", func(t *testing.T) {
		failed := errors.New("no deadline")
		_, read, err := ClientHelloSNI(&deadlineReader{r: bytes.NewReader(whole), errs: []error{failed}})
		require.ErrorIs(t, err, failed)
		require.Empty(t, read)
		name, read, err := ClientHelloSNI(&deadlineReader{r: bytes.NewReader(whole), errs: []error{nil, failed}})
		require.ErrorIs(t, err, failed)
		require.Empty(t, name)
		require.Equal(t, whole, read)
	})
}

// slowReader takes a second for each read.
type slowReader struct{ r io.Reader }

func (s slowReader) Read(p []byte) (int, error) {
	time.Sleep(time.Second)
	return s.r.Read(p)
}

// deadlineReader answers each SetReadDeadline with the next of errs.
type deadlineReader struct {
	r    io.Reader
	errs []error
}

func (d *deadlineReader) Read(p []byte) (int, error) { return d.r.Read(p) }

func (d *deadlineReader) SetReadDeadline(time.Time) error {
	err := d.errs[0]
	d.errs = d.errs[1:]
	return err
}

// goServerName is the server name crypto/tls reads from raw, or "" when it
// reads none or refuses the hello.
func goServerName(raw []byte) string {
	name := ""
	conf := &tls.Config{GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
		name = h.ServerName
		return nil, errors.New("seen")
	}}
	_ = tls.Server(replayConn{r: bytes.NewReader(raw)}, conf).Handshake()
	return name
}

// replayConn is a net.Conn that reads from r and drops what is written.
type replayConn struct {
	net.Conn
	r io.Reader
}

func (c replayConn) Read(p []byte) (int, error)  { return c.r.Read(p) }
func (c replayConn) Write(p []byte) (int, error) { return len(p), nil }
func (c replayConn) Close() error                { return nil }

// FuzzClientHelloSNI holds the parser to the bounds it promises and to
// crypto/tls: the relaying and the serving node never read different names.
func FuzzClientHelloSNI(f *testing.F) {
	for _, file := range []string{"tls-openssl.hex", "tls-openssl-tls12.hex", "tls-openssl-fragmented.hex", "tls-openssl-no-sni.hex"} {
		f.Add(recording(f, file)[0])
	}
	f.Add(records(hello(sniExt("A.example"), ext(16, vec(2, vec(1, []byte("h2"))))), 7))
	f.Add([]byte("GET / HTTP/1.1\r\n\r\n"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		name, read, err := ClientHelloSNI(bytes.NewReader(raw))
		if len(read) > maxHelloBytes || !bytes.Equal(read, raw[:len(read)]) {
			t.Fatalf("read %d bytes that are not the start of the input", len(read))
		}
		if (err == nil) != (name != "") {
			t.Fatalf("name %q with error %v", name, err)
		}
		theirs := strings.ToLower(goServerName(raw))
		switch {
		case err == nil && theirs != "" && theirs != name:
			t.Fatalf("read the name %q, crypto/tls %q", name, theirs)
		case errors.Is(err, ErrNoSNI) && theirs != "":
			t.Fatalf("read no name, crypto/tls %q", theirs)
		}
	})
}
