package pgwire

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config holds connection parameters parsed from a PostgreSQL DSN URL.
type Config struct {
	Addr     string
	User     string
	Password string
	Database string
	DialTimeout time.Duration
	IOTimeout   time.Duration
}

// ParseDSN parses a postgres:// or postgresql:// connection string.
func ParseDSN(dsn string) (Config, error) {
	u, err := url.Parse(strings.TrimSpace(dsn))
	if err != nil {
		return Config{}, fmt.Errorf("parse dsn: %w", err)
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return Config{}, fmt.Errorf("unsupported dsn scheme %q (expected postgres://)", u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		host = "127.0.0.1"
	}
	port := u.Port()
	if port == "" {
		port = "5432"
	}
	user := "postgres"
	var pass string
	if u.User != nil {
		if u.User.Username() != "" {
			user = u.User.Username()
		}
		pass, _ = u.User.Password()
	}
	db := strings.TrimPrefix(u.Path, "/")
	if db == "" {
		db = user
	}
	return Config{
		Addr:        net.JoinHostPort(host, port),
		User:        user,
		Password:    pass,
		Database:    db,
		DialTimeout: 3 * time.Second,
		IOTimeout:   5 * time.Second,
	}, nil
}

// Client is a lightweight, thread-safe PostgreSQL v3 wire-protocol client
// using only the Go standard library (supports trust, cleartext, md5, and scram-sha-256).
type Client struct {
	cfg    Config
	mu     sync.Mutex
	closed bool
	pool   chan net.Conn
}

// NewClient creates a pooled PostgreSQL client for the given DSN.
func NewClient(dsn string) (*Client, error) {
	cfg, err := ParseDSN(dsn)
	if err != nil {
		return nil, err
	}
	return &Client{
		cfg:  cfg,
		pool: make(chan net.Conn, 4),
	}, nil
}

// Close closes all idle connections in the pool.
func (c *Client) Close() error {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	for {
		select {
		case conn := <-c.pool:
			terminateConn(conn)
		default:
			return nil
		}
	}
}

// QuoteLiteral escapes a string literal safely for PostgreSQL standard_conforming_strings.
func QuoteLiteral(s string) string {
	clean := strings.ReplaceAll(s, "\x00", "")
	escaped := strings.ReplaceAll(clean, "'", "''")
	return "'" + escaped + "'"
}

// Ping verifies database connectivity by executing SELECT 1.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.Query(ctx, "SELECT 1;")
	return err
}

// Exec executes a simple SQL statement and discards returned rows.
func (c *Client) Exec(ctx context.Context, sql string) error {
	_, err := c.Query(ctx, sql)
	return err
}

// Query runs a single PostgreSQL Simple Query ('Q') and returns text rows.
// If an idle pooled connection was dropped (e.g., postgres-0 Pod restarted), it transparently reconnects once.
func (c *Client) Query(ctx context.Context, sql string) ([][]string, error) {
	conn, fromPool, err := c.acquire(ctx)
	if err != nil {
		return nil, err
	}
	rows, qErr, fatalConnErr := c.execSimpleQuery(ctx, conn, sql)
	if fatalConnErr {
		_ = conn.Close()
		if fromPool {
			// Retry once on a fresh TCP connection if the pooled socket was stale
			conn2, _, err2 := c.acquireFresh(ctx)
			if err2 != nil {
				return nil, err2
			}
			rows2, qErr2, fatal2 := c.execSimpleQuery(ctx, conn2, sql)
			if fatal2 {
				_ = conn2.Close()
			} else {
				c.release(conn2)
			}
			return rows2, qErr2
		}
		return nil, qErr
	}
	c.release(conn)
	return rows, qErr
}

func (c *Client) acquire(ctx context.Context) (net.Conn, bool, error) {
	select {
	case conn := <-c.pool:
		return conn, true, nil
	default:
		return c.acquireFresh(ctx)
	}
}

func (c *Client) acquireFresh(ctx context.Context) (net.Conn, bool, error) {
	d := net.Dialer{Timeout: c.cfg.DialTimeout}
	conn, err := d.DialContext(ctx, "tcp", c.cfg.Addr)
	if err != nil {
		return nil, false, fmt.Errorf("dial postgres %s: %w", c.cfg.Addr, err)
	}
	if err := conn.SetDeadline(c.deadline(ctx)); err != nil {
		_ = conn.Close()
		return nil, false, err
	}
	if err := c.handshake(conn); err != nil {
		_ = conn.Close()
		return nil, false, err
	}
	return conn, false, nil
}

func (c *Client) release(conn net.Conn) {
	_ = conn.SetDeadline(time.Time{})
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		terminateConn(conn)
		return
	}
	select {
	case c.pool <- conn:
	default:
		terminateConn(conn)
	}
}

func (c *Client) deadline(ctx context.Context) time.Time {
	dl := time.Now().Add(c.cfg.IOTimeout)
	if ctxDL, ok := ctx.Deadline(); ok && ctxDL.Before(dl) {
		return ctxDL
	}
	return dl
}

func terminateConn(conn net.Conn) {
	_ = conn.SetWriteDeadline(time.Now().Add(250 * time.Millisecond))
	_, _ = conn.Write([]byte{'X', 0, 0, 0, 4})
	_ = conn.Close()
}

func (c *Client) handshake(conn net.Conn) error {
	var body bytes.Buffer
	_ = binary.Write(&body, binary.BigEndian, int32(196608)) // Protocol 3.0
	writeCString(&body, "user")
	writeCString(&body, c.cfg.User)
	writeCString(&body, "database")
	writeCString(&body, c.cfg.Database)
	writeCString(&body, "client_encoding")
	writeCString(&body, "UTF8")
	body.WriteByte(0)

	var frame bytes.Buffer
	_ = binary.Write(&frame, binary.BigEndian, int32(body.Len()+4))
	frame.Write(body.Bytes())
	if _, err := conn.Write(frame.Bytes()); err != nil {
		return fmt.Errorf("write startup: %w", err)
	}

	var scram *scramState
	for {
		typ, payload, err := readMessage(conn)
		if err != nil {
			return fmt.Errorf("startup read: %w", err)
		}
		switch typ {
		case 'R':
			if len(payload) < 4 {
				return errors.New("short auth payload")
			}
			authType := int32(binary.BigEndian.Uint32(payload[:4]))
			switch authType {
			case 0:
				// AuthenticationOk; wait for ReadyForQuery ('Z')
			case 3:
				// Cleartext password
				var pw bytes.Buffer
				writeCString(&pw, c.cfg.Password)
				if err := writeTypedMsg(conn, 'p', pw.Bytes()); err != nil {
					return err
				}
			case 5:
				// MD5 password
				if len(payload) < 8 {
					return errors.New("short md5 salt")
				}
				salt := payload[4:8]
				h1 := md5.Sum([]byte(c.cfg.Password + c.cfg.User))
				h1Hex := hex.EncodeToString(h1[:])
				var m2 bytes.Buffer
				m2.WriteString(h1Hex)
				m2.Write(salt)
				h2 := md5.Sum(m2.Bytes())
				var pw bytes.Buffer
				writeCString(&pw, "md5"+hex.EncodeToString(h2[:]))
				if err := writeTypedMsg(conn, 'p', pw.Bytes()); err != nil {
					return err
				}
			case 10:
				// AuthenticationSASL (SCRAM-SHA-256)
				mechs := string(payload[4:])
				if !strings.Contains(mechs, "SCRAM-SHA-256") {
					return fmt.Errorf("unsupported SASL mechanisms: %q", mechs)
				}
				st, initPayload, err := startSCRAM(c.cfg.Password)
				if err != nil {
					return err
				}
				scram = st
				if err := writeTypedMsg(conn, 'p', initPayload); err != nil {
					return err
				}
			case 11:
				// AuthenticationSASLContinue
				if scram == nil {
					return errors.New("unexpected SASLContinue")
				}
				respPayload, err := scram.stepContinue(string(payload[4:]))
				if err != nil {
					return err
				}
				if err := writeTypedMsg(conn, 'p', respPayload); err != nil {
					return err
				}
			case 12:
				// AuthenticationSASLFinal
				if scram == nil {
					return errors.New("unexpected SASLFinal")
				}
				if err := scram.verifyServerFinal(string(payload[4:])); err != nil {
					return err
				}
			default:
				return fmt.Errorf("unsupported postgres auth type %d", authType)
			}
		case 'E':
			return parsePGError(payload)
		case 'Z':
			return nil
		}
	}
}

func (c *Client) execSimpleQuery(ctx context.Context, conn net.Conn, sql string) ([][]string, error, bool) {
	if err := conn.SetDeadline(c.deadline(ctx)); err != nil {
		return nil, err, true
	}
	var q bytes.Buffer
	writeCString(&q, sql)
	if err := writeTypedMsg(conn, 'Q', q.Bytes()); err != nil {
		return nil, err, true
	}

	var rows [][]string
	var queryErr error
	for {
		typ, payload, err := readMessage(conn)
		if err != nil {
			return nil, err, true
		}
		switch typ {
		case 'D': // DataRow
			row, err := parseDataRow(payload)
			if err != nil {
				return nil, err, true
			}
			rows = append(rows, row)
		case 'E': // ErrorResponse (SQL error, connection still valid once 'Z' arrives)
			queryErr = parsePGError(payload)
		case 'Z': // ReadyForQuery
			return rows, queryErr, false
		}
	}
}

func parseDataRow(payload []byte) ([]string, error) {
	if len(payload) < 2 {
		return nil, errors.New("short DataRow")
	}
	cols := int(binary.BigEndian.Uint16(payload[:2]))
	pos := 2
	out := make([]string, cols)
	for i := 0; i < cols; i++ {
		if pos+4 > len(payload) {
			return nil, errors.New("truncated DataRow column length")
		}
		colLen := int(int32(binary.BigEndian.Uint32(payload[pos : pos+4])))
		pos += 4
		if colLen == -1 {
			out[i] = ""
			continue
		}
		if colLen < 0 || pos+colLen > len(payload) {
			return nil, errors.New("truncated DataRow value")
		}
		out[i] = string(payload[pos : pos+colLen])
		pos += colLen
	}
	return out, nil
}

func parsePGError(payload []byte) error {
	var code, msg string
	for i := 0; i < len(payload) && payload[i] != 0; {
		field := payload[i]
		i++
		end := bytes.IndexByte(payload[i:], 0)
		if end < 0 {
			break
		}
		val := string(payload[i : i+end])
		i += end + 1
		switch field {
		case 'C':
			code = val
		case 'M':
			msg = val
		}
	}
	if msg == "" {
		msg = "unknown postgres error"
	}
	return fmt.Errorf("postgres error (%s): %s", code, msg)
}

func writeCString(b *bytes.Buffer, s string) {
	b.WriteString(s)
	b.WriteByte(0)
}

func writeTypedMsg(w io.Writer, typ byte, payload []byte) error {
	var hdr [5]byte
	hdr[0] = typ
	binary.BigEndian.PutUint32(hdr[1:5], uint32(len(payload)+4))
	if _, err := w.Write(hdr[:]); err != nil {
		return err
	}
	if len(payload) > 0 {
		_, err := w.Write(payload)
		return err
	}
	return nil
}

func readMessage(r io.Reader) (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, err
	}
	msgLen := int(int32(binary.BigEndian.Uint32(hdr[1:5])))
	if msgLen < 4 || msgLen > 16*1024*1024 {
		return 0, nil, fmt.Errorf("invalid postgres frame length %d", msgLen)
	}
	payload := make([]byte, msgLen-4)
	if len(payload) > 0 {
		if _, err := io.ReadFull(r, payload); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], payload, nil
}

// --- Pure-stdlib RFC 5802 SCRAM-SHA-256 implementation ---

type scramState struct {
	password        string
	clientNonce     string
	clientFirstBare string
	expectedServerV string
}

func startSCRAM(password string) (*scramState, []byte, error) {
	rawNonce := make([]byte, 18)
	if _, err := rand.Read(rawNonce); err != nil {
		return nil, nil, err
	}
	cNonce := base64.StdEncoding.EncodeToString(rawNonce)
	bare := "n=,r=" + cNonce
	clientFirst := "n,," + bare

	var buf bytes.Buffer
	writeCString(&buf, "SCRAM-SHA-256")
	_ = binary.Write(&buf, binary.BigEndian, int32(len(clientFirst)))
	buf.WriteString(clientFirst)
	return &scramState{
		password:        password,
		clientNonce:     cNonce,
		clientFirstBare: bare,
	}, buf.Bytes(), nil
}

func (s *scramState) stepContinue(serverFirst string) ([]byte, error) {
	var sNonce, saltB64 string
	var iter int
	for _, part := range strings.Split(serverFirst, ",") {
		switch {
		case strings.HasPrefix(part, "r="):
			sNonce = part[2:]
		case strings.HasPrefix(part, "s="):
			saltB64 = part[2:]
		case strings.HasPrefix(part, "i="):
			n, err := strconv.Atoi(part[2:])
			if err != nil {
				return nil, fmt.Errorf("invalid scram iteration count: %w", err)
			}
			iter = n
		}
	}
	if !strings.HasPrefix(sNonce, s.clientNonce) || saltB64 == "" || iter < 1 {
		return nil, errors.New("invalid SCRAM-SHA-256 server-first-message")
	}
	salt, err := base64.StdEncoding.DecodeString(saltB64)
	if err != nil {
		return nil, fmt.Errorf("decode scram salt: %w", err)
	}

	saltedPass := pbkdf2SHA256([]byte(s.password), salt, iter, 32)
	clientKey := hmacSHA256(saltedPass, []byte("Client Key"))
	storedKey := sha256.Sum256(clientKey)
	serverKey := hmacSHA256(saltedPass, []byte("Server Key"))

	clientFinalNoProof := "c=biws,r=" + sNonce
	authMsg := []byte(s.clientFirstBare + "," + serverFirst + "," + clientFinalNoProof)

	clientSig := hmacSHA256(storedKey[:], authMsg)
	proof := make([]byte, len(clientKey))
	for i := range clientKey {
		proof[i] = clientKey[i] ^ clientSig[i]
	}
	serverSig := hmacSHA256(serverKey, authMsg)
	s.expectedServerV = base64.StdEncoding.EncodeToString(serverSig)

	clientFinal := clientFinalNoProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	return []byte(clientFinal), nil
}

func (s *scramState) verifyServerFinal(serverFinal string) error {
	if !strings.HasPrefix(serverFinal, "v=") {
		return fmt.Errorf("unexpected SCRAM server-final: %q", serverFinal)
	}
	if !hmac.Equal([]byte(serverFinal[2:]), []byte(s.expectedServerV)) {
		return errors.New("SCRAM server signature mismatch")
	}
	return nil
}

func hmacSHA256(key, data []byte) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write(data)
	return mac.Sum(nil)
}

func pbkdf2SHA256(password, salt []byte, iter, keyLen int) []byte {
	numBlocks := (keyLen + sha256.Size - 1) / sha256.Size
	out := make([]byte, 0, numBlocks*sha256.Size)
	for block := 1; block <= numBlocks; block++ {
		mac := hmac.New(sha256.New, password)
		mac.Write(salt)
		var blk [4]byte
		binary.BigEndian.PutUint32(blk[:], uint32(block))
		mac.Write(blk[:])
		u := mac.Sum(nil)
		t := make([]byte, len(u))
		copy(t, u)
		for i := 1; i < iter; i++ {
			mac.Reset()
			mac.Write(u)
			u = mac.Sum(u[:0])
			for j := range t {
				t[j] ^= u[j]
			}
		}
		out = append(out, t...)
	}
	return out[:keyLen]
}
