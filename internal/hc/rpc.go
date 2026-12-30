// Package hc speaks herdr-core's OpenRPC 1.3.2 JSON-RPC protocol (generation 1)
// over `hc connect` stdio or an explicit Unix socket, and exposes the terminals
// that report status (OSC 7501) as herdr.Agent values.
package hc

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

const (
	protocolGeneration = 1
	maxMessage         = 32 << 20 // file.read may return up to 8 MB of text
	notificationQueue  = 4096
)

// Dialer opens one new protocol connection. A subscription needs its own
// connection because a subscribed plain connection carries only notifications.
type Dialer interface {
	Dial(context.Context) (io.ReadWriteCloser, error)
}

// CommandDialer runs `hc connect`, so SSH-linked machines and the default
// session resolve exactly as the hc CLI resolves them.
type CommandDialer struct {
	Path    string // hc binary; default "hc"
	Session string // optional --session
}

func (d CommandDialer) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	path := d.Path
	if path == "" {
		path = "hc"
	}
	args := []string{"connect"}
	if d.Session != "" {
		args = append(args, "--session", d.Session)
	}
	cmd := exec.Command(path, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s connect: %w", path, err)
	}
	return &processConn{cmd: cmd, stdin: stdin, stdout: stdout}, nil
}

type processConn struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser
	once   sync.Once
}

func (p *processConn) Read(b []byte) (int, error)  { return p.stdout.Read(b) }
func (p *processConn) Write(b []byte) (int, error) { return p.stdin.Write(b) }
func (p *processConn) Close() error {
	p.once.Do(func() {
		_ = p.stdin.Close()
		done := make(chan struct{})
		go func() { _ = p.cmd.Wait(); close(done) }()
		go func() {
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				_ = p.cmd.Process.Kill()
			}
		}()
	})
	return nil
}

// SocketDialer connects to an explicit hc Unix socket.
type SocketDialer struct{ Path string }

func (d SocketDialer) Dial(ctx context.Context) (io.ReadWriteCloser, error) {
	var dialer net.Dialer
	return dialer.DialContext(ctx, "unix", d.Path)
}

// RPCError is a JSON-RPC error with herdr-core's stable data.kind.
type RPCError struct {
	Code    int
	Kind    string
	Message string
}

func (e *RPCError) Error() string {
	if e.Kind != "" {
		return "hc: " + e.Kind
	}
	return "hc: " + e.Message
}

// Is makes every application error match herdr.ErrRejected, and a refusal by a
// blocked terminal also match herdr.ErrBlocked.
func (e *RPCError) Is(target error) bool {
	return target == herdr.ErrRejected || (target == herdr.ErrBlocked && e.Kind == "blocked")
}

// Notification is a server-initiated message (event, heartbeat, missed, ...).
type Notification struct {
	Method string
	Params json.RawMessage
}

type response struct {
	ID     json.RawMessage `json:"id"`
	Result json.RawMessage `json:"result"`
	Error  *struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	} `json:"error"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

// conn multiplexes calls by ID and funnels notifications into a bounded queue.
// A full queue marks the connection overflowed instead of blocking replies;
// the watcher resubscribes to recover an authoritative snapshot.
type conn struct {
	rw       io.ReadWriteCloser
	writeMu  sync.Mutex
	mu       sync.Mutex
	pending  map[int64]chan response
	nextID   atomic.Int64
	notes    chan Notification
	done     chan struct{}
	err      error
	overflow atomic.Bool
	hello    helloResult
}

type helloResult struct {
	Core struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"core"`
	Generation int      `json:"generation"`
	Version    string   `json:"version"`
	Methods    []string `json:"methods"`
}

func newConn(rw io.ReadWriteCloser) *conn {
	c := &conn{rw: rw, pending: make(map[int64]chan response), notes: make(chan Notification, notificationQueue), done: make(chan struct{})}
	go c.readLoop()
	return c
}

func (c *conn) readLoop() {
	reader := bufio.NewReaderSize(c.rw, 64*1024)
	var failure error
	for {
		line, err := readLine(reader)
		if err != nil {
			failure = err
			break
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var message response
		if err := json.Unmarshal(line, &message); err != nil {
			failure = errors.New("hc sent invalid JSON")
			break
		}
		if message.Method != "" {
			select {
			case c.notes <- Notification{Method: message.Method, Params: message.Params}:
			default:
				c.overflow.Store(true)
			}
			continue
		}
		var id int64
		if json.Unmarshal(message.ID, &id) != nil {
			continue
		}
		c.mu.Lock()
		waiter := c.pending[id]
		delete(c.pending, id)
		c.mu.Unlock()
		if waiter != nil {
			waiter <- message
		}
	}
	if failure == io.EOF {
		failure = io.ErrUnexpectedEOF
	}
	c.mu.Lock()
	c.err = failure
	close(c.done)
	for id, waiter := range c.pending {
		delete(c.pending, id)
		close(waiter)
	}
	c.mu.Unlock()
}

func readLine(reader *bufio.Reader) ([]byte, error) {
	var line []byte
	for {
		chunk, err := reader.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > maxMessage {
			return nil, errors.New("hc message is too large")
		}
		if err == bufio.ErrBufferFull {
			continue
		}
		return line, err
	}
}

func (c *conn) closed() bool {
	select {
	case <-c.done:
		return true
	default:
		return false
	}
}

func (c *conn) failure() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		return io.ErrClosedPipe
	}
	return c.err
}

func (c *conn) close() { _ = c.rw.Close() }

// call sends one request and waits for its reply. A canceled context abandons
// the wait but not the request: callers must treat that as outcome unknown.
func (c *conn) call(ctx context.Context, method string, params, result any) error {
	id := c.nextID.Add(1)
	reply := make(chan response, 1)
	c.mu.Lock()
	if c.err != nil || c.closed() {
		c.mu.Unlock()
		return c.failure()
	}
	c.pending[id] = reply
	c.mu.Unlock()
	forget := func() {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
	}
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": id, "method": method, "params": params})
	if err != nil {
		forget()
		return err
	}
	c.writeMu.Lock()
	_, err = c.rw.Write(append(body, '\n'))
	c.writeMu.Unlock()
	if err != nil {
		forget()
		return err
	}
	select {
	case message, ok := <-reply:
		if !ok {
			return c.failure()
		}
		if message.Error != nil {
			var data struct {
				Kind string `json:"kind"`
			}
			_ = json.Unmarshal(message.Error.Data, &data)
			return &RPCError{Code: message.Error.Code, Kind: data.Kind, Message: message.Error.Message}
		}
		if result != nil && len(message.Result) > 0 {
			if err := json.Unmarshal(message.Result, result); err != nil {
				return fmt.Errorf("decode hc %s result: %w", method, err)
			}
		}
		return nil
	case <-ctx.Done():
		forget()
		return ctx.Err()
	case <-c.done:
		forget()
		return c.failure()
	}
}

func dial(ctx context.Context, dialer Dialer) (*conn, error) {
	rw, err := dialer.Dial(ctx)
	if err != nil {
		return nil, err
	}
	c := newConn(rw)
	var hello helloResult
	if err := c.call(ctx, "hello", map[string]any{"generation": protocolGeneration}, &hello); err != nil {
		c.close()
		return nil, fmt.Errorf("hc hello: %w", err)
	}
	if hello.Generation != protocolGeneration {
		c.close()
		return nil, fmt.Errorf("hc speaks protocol generation %d; this adapter needs %d", hello.Generation, protocolGeneration)
	}
	for _, required := range []string{"events.subscribe", "terminal.get", "terminal.send", "terminal.interrupt", "terminal.read"} {
		if !contains(hello.Methods, required) {
			c.close()
			return nil, fmt.Errorf("hc %s lacks method %s", hello.Version, required)
		}
	}
	c.hello = hello
	return c, nil
}

func contains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// Client issues request/response calls over one lazily opened connection that
// reconnects after a transport failure. Idempotent reads retry once; a
// request that may already have been delivered is never replayed.
type Client struct {
	dialer Dialer
	mu     sync.Mutex
	rpc    *conn
}

func NewClient(dialer Dialer) *Client { return &Client{dialer: dialer} }

// Close drops the shared connection.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rpc != nil {
		c.rpc.close()
		c.rpc = nil
	}
}

func (c *Client) connection(ctx context.Context) (*conn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rpc != nil && !c.rpc.closed() {
		return c.rpc, nil
	}
	if c.rpc != nil {
		c.rpc.close()
		c.rpc = nil
	}
	opened, err := dial(ctx, c.dialer)
	if err != nil {
		return nil, err
	}
	c.rpc = opened
	return opened, nil
}

// CoreID returns the connected core's permanent ID, connecting if needed.
func (c *Client) CoreID(ctx context.Context) (string, error) {
	connection, err := c.connection(ctx)
	if err != nil {
		return "", err
	}
	return connection.hello.Core.ID, nil
}

// Call performs one request. With idempotent set, a connection that died before
// replying is replaced and the request is repeated once.
func (c *Client) Call(ctx context.Context, method string, params, result any, idempotent bool) error {
	attempts := 1
	if idempotent {
		attempts = 2
	}
	var err error
	for range attempts {
		var connection *conn
		connection, err = c.connection(ctx)
		if err != nil {
			continue
		}
		err = connection.call(ctx, method, params, result)
		var rpcErr *RPCError
		if err == nil || errors.As(err, &rpcErr) || ctx.Err() != nil {
			return err
		}
	}
	return err
}
