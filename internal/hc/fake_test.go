package hc

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"sync"
	"testing"
)

// fakeCore is an in-memory hc JSON-RPC server. It never touches a real core.
type fakeCore struct {
	t         *testing.T
	mu        sync.Mutex
	terminals map[string]Terminal
	seq       uint64
	files     map[string]string // "machine|path" -> text
	calls     []call
	subs      []*fakeConn
	dials     int
	subscribe int
	errors    map[string]string // method -> data.kind
	generate  int
	outcomes  []string // terminal.interrupt outcomes in order; then "stopped"
	stopKey   string   // terminal.interrupt key; "esc" when empty
}

type call struct {
	Method string
	Params map[string]any
}

type fakeConn struct {
	core *fakeCore
	rw   net.Conn
	wmu  sync.Mutex

	subscribed bool // serve goroutine only
}

func newFakeCore(t *testing.T, terminals ...Terminal) *fakeCore {
	core := &fakeCore{t: t, terminals: map[string]Terminal{}, files: map[string]string{}, errors: map[string]string{}, seq: 100}
	for _, terminal := range terminals {
		core.terminals[terminal.Address] = terminal
	}
	return core
}

func (c *fakeCore) Dial(context.Context) (io.ReadWriteCloser, error) {
	client, server := net.Pipe()
	c.mu.Lock()
	c.dials++
	c.mu.Unlock()
	conn := &fakeConn{core: c, rw: server}
	go conn.serve()
	return client, nil
}

func (c *fakeConn) write(v any) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	body, _ := json.Marshal(v)
	_, _ = c.rw.Write(append(body, '\n'))
}

func (c *fakeConn) serve() {
	defer c.rw.Close()
	scanner := bufio.NewScanner(c.rw)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)
	for scanner.Scan() {
		var request struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
			Params map[string]any  `json:"params"`
		}
		if json.Unmarshal(scanner.Bytes(), &request) != nil {
			return
		}
		if c.subscribed {
			// Like hc 0.1.23, a subscribed connection only streams events.
			continue
		}
		c.subscribed = request.Method == "events.subscribe"
		core := c.core
		core.mu.Lock()
		core.calls = append(core.calls, call{Method: request.Method, Params: request.Params})
		kind := core.errors[request.Method]
		core.mu.Unlock()
		if kind != "" {
			c.write(map[string]any{"jsonrpc": "2.0", "id": request.ID, "error": map[string]any{"code": -32000, "message": kind, "data": map[string]any{"kind": kind}}})
			continue
		}
		c.write(map[string]any{"jsonrpc": "2.0", "id": request.ID, "result": c.result(request.Method, request.Params)})
	}
}

func (c *fakeConn) result(method string, params map[string]any) any {
	core := c.core
	core.mu.Lock()
	defer core.mu.Unlock()
	switch method {
	case "hello":
		return map[string]any{"generation": 1, "version": "0.1.23", "framed": false, "features": []string{},
			"core":    map[string]any{"id": "core-1", "name": "studio"},
			"methods": []string{"hello", "events.subscribe", "terminal.get", "terminal.send", "terminal.interrupt", "terminal.read", "file.read"}}
	case "events.subscribe":
		core.subscribe++
		core.subs = append(core.subs, c)
		list := make([]Terminal, 0, len(core.terminals))
		for _, terminal := range core.terminals {
			list = append(list, terminal)
		}
		return map[string]any{"seq": core.seq, "terminals": list}
	case "terminal.get":
		address, _ := params["terminal"].(string)
		terminal, ok := core.terminals[address]
		if !ok {
			return nil
		}
		return terminal
	case "terminal.read":
		return map[string]any{"text": "screen text", "complete": true, "how": "screen"}
	case "terminal.send":
		return map[string]any{"turn": 1, "started": true}
	case "terminal.interrupt":
		outcome, key := "stopped", "esc"
		if len(core.outcomes) > 0 {
			outcome, core.outcomes = core.outcomes[0], core.outcomes[1:]
		}
		if core.stopKey != "" {
			key = core.stopKey
		}
		return map[string]any{"outcome": outcome, "key": key}
	case "file.read":
		machine, _ := params["on"].(string)
		path, _ := params["path"].(string)
		text, ok := core.files[machine+"|"+path]
		if !ok {
			return nil
		}
		return map[string]any{"text": text, "first": 1, "last": 1, "lines": 1}
	}
	return nil
}

// notify sends one notification to every subscribed connection.
func (c *fakeCore) notify(method string, params any) {
	c.mu.Lock()
	subs := append([]*fakeConn(nil), c.subs...)
	c.mu.Unlock()
	for _, sub := range subs {
		sub.write(map[string]any{"jsonrpc": "2.0", "method": method, "params": params})
	}
}

func (c *fakeCore) event(terminal, kind string, data any) uint64 {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()
	c.notify("event", map[string]any{"seq": seq, "terminal": terminal, "type": kind, "data": data})
	return seq
}

func (c *fakeCore) set(terminal Terminal) {
	c.mu.Lock()
	c.terminals[terminal.Address] = terminal
	c.mu.Unlock()
}

func (c *fakeCore) remove(address string) {
	c.mu.Lock()
	delete(c.terminals, address)
	c.mu.Unlock()
}

func (c *fakeCore) subscribeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.subscribe
}

func (c *fakeCore) callsTo(method string) []call {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []call
	for _, recorded := range c.calls {
		if recorded.Method == method {
			out = append(out, recorded)
		}
	}
	return out
}

// dropSubscribers closes every subscription connection, as a crashed core would.
func (c *fakeCore) dropSubscribers() {
	c.mu.Lock()
	subs := c.subs
	c.subs = nil
	c.mu.Unlock()
	for _, sub := range subs {
		sub.rw.Close()
	}
}

func agentTerminal(address, app, state string) Terminal {
	return Terminal{
		Address: address, State: "live", Reported: true, Cwd: "/work", Title: "Task",
		Status:     &Status{App: app, State: state},
		Foreground: &Foreground{PID: 4242, Name: app, Argv: []string{app}, Cwd: "/work"},
	}
}
