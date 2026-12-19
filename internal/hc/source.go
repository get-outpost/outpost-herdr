package hc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

const (
	heartbeatTimeout = 45 * time.Second // hc heartbeats every 15 s
	rebuildInterval  = 2 * time.Second
	callTimeout      = 5 * time.Second
	sendTimeout      = 60 * time.Second // terminal.send waits for unsent drafts
	interruptTimeout = 30 * time.Second
	minBackoff       = 200 * time.Millisecond
	maxBackoff       = 5 * time.Second
	remoteTTL        = 30 * time.Second
)

// Options configures a Source. Zero values select sensible defaults.
type Options struct {
	Logger *slog.Logger
}

// Source implements herdr.Source on herdr-core.
type Source struct {
	dialer   Dialer
	client   *Client
	resolver *resolver
	logger   *slog.Logger

	cacheMu sync.Mutex
	remote  map[string]cached
}

type cached struct {
	key   string
	res   Resolution
	at    time.Time
	tries int
}

var _ herdr.Source = (*Source)(nil)

func NewSource(dialer Dialer, options Options) *Source {
	logger := options.Logger
	if logger == nil {
		logger = slog.Default()
	}
	client := NewClient(dialer)
	return &Source{
		dialer: dialer, client: client, logger: logger,
		resolver: newResolver(rpcFileReader{client: client}),
		remote:   make(map[string]cached),
	}
}

// Close releases the shared request connection.
func (s *Source) Close() { s.client.Close() }

// CoreID returns the connected core's permanent ID.
func (s *Source) CoreID(ctx context.Context) (string, error) { return s.client.CoreID(ctx) }

type consumeError struct{ error }

func (e consumeError) Unwrap() error { return e.error }

// Watch subscribes, emits an authoritative snapshot, then folds ordered events
// into new snapshots. A lost stream, a missed notice or a silent core
// resubscribes and emits a fresh atomic snapshot. It returns only when ctx is
// canceled or consume fails.
func (s *Source) Watch(ctx context.Context, consume func(herdr.Snapshot) error) error {
	delay := minBackoff
	var last []herdr.Agent
	emitted := false
	for {
		established, err := s.watchOnce(ctx, consume, &last, &emitted)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var failure consumeError
		if errors.As(err, &failure) {
			return failure.error
		}
		if established {
			delay = minBackoff
		}
		s.logger.Warn("herdr-core stream lost; resubscribing", "error", err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, maxBackoff)
	}
}

type eventParams struct {
	Seq      uint64          `json:"seq"`
	Terminal string          `json:"terminal"`
	Type     string          `json:"type"`
	Data     json.RawMessage `json:"data"`
}

type snapshotParams struct {
	Seq       uint64     `json:"seq"`
	Terminals []Terminal `json:"terminals"`
}

func (s *Source) watchOnce(ctx context.Context, consume func(herdr.Snapshot) error, last *[]herdr.Agent, emitted *bool) (bool, error) {
	c, err := dial(ctx, s.dialer)
	if err != nil {
		return false, err
	}
	defer c.close()
	var sub struct {
		Seq       uint64     `json:"seq"`
		Terminals []Terminal `json:"terminals"`
	}
	if err := c.call(ctx, "events.subscribe", map[string]any{}, &sub); err != nil {
		return false, fmt.Errorf("events.subscribe: %w", err)
	}
	coreID := c.hello.Core.ID
	terminals := make(map[string]Terminal, len(sub.Terminals))
	for _, t := range sub.Terminals {
		terminals[t.Address] = t
	}
	seq := sub.Seq

	emit := func() error {
		agents := s.build(ctx, coreID, terminals)
		if *emitted && reflect.DeepEqual(agents, *last) {
			return nil
		}
		if err := consume(herdr.Snapshot{Agents: agents}); err != nil {
			return consumeError{err}
		}
		*last, *emitted = agents, true
		return nil
	}
	if err := emit(); err != nil {
		return true, err
	}

	ticker := time.NewTicker(rebuildInterval)
	defer ticker.Stop()
	silence := time.NewTimer(heartbeatTimeout)
	defer silence.Stop()
	for {
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case <-c.done:
			return true, c.failure()
		case <-silence.C:
			return true, errors.New("no heartbeat from herdr-core")
		case <-ticker.C:
			if err := emit(); err != nil {
				return true, err
			}
		case note := <-c.notes:
			if c.overflow.Load() {
				return true, errors.New("notification backlog overflow")
			}
			if !silence.Stop() {
				select {
				case <-silence.C:
				default:
				}
			}
			silence.Reset(heartbeatTimeout)
			dirty := false
			for {
				changed, err := s.handle(ctx, c, note, terminals, &seq)
				if err != nil {
					return true, err
				}
				dirty = dirty || changed
				select {
				case note = <-c.notes:
					continue
				default:
				}
				break
			}
			if dirty {
				if err := emit(); err != nil {
					return true, err
				}
			}
		}
	}
}

// handle folds one notification into the terminal map. It reports whether the
// map changed. A non-nil error forces a resubscribe.
func (s *Source) handle(ctx context.Context, c *conn, note Notification, terminals map[string]Terminal, seq *uint64) (bool, error) {
	switch note.Method {
	case "heartbeat":
		return false, nil
	case "missed", "snapshot":
		var fresh snapshotParams
		if err := json.Unmarshal(note.Params, &fresh); err != nil || fresh.Terminals == nil {
			// A bare missed notice: recover with a fresh atomic snapshot.
			return false, errors.New("herdr-core reported missed events")
		}
		clear(terminals)
		for _, t := range fresh.Terminals {
			terminals[t.Address] = t
		}
		*seq = fresh.Seq
		return true, nil
	case "event":
	default:
		return false, nil
	}
	var event eventParams
	if err := json.Unmarshal(note.Params, &event); err != nil {
		return false, errors.New("herdr-core sent an invalid event")
	}
	if event.Seq <= *seq {
		return false, nil
	}
	*seq = event.Seq
	address := event.Terminal
	if address == "" {
		return false, nil
	}
	current, known := terminals[address]
	switch event.Type {
	case "size", "doc":
		return false, nil
	case "removed":
		_, existed := terminals[address]
		delete(terminals, address)
		return existed, nil
	case "status":
		if !known {
			return s.refresh(ctx, c, address, terminals)
		}
		var data struct {
			Reported *bool   `json:"reported"`
			Status   *Status `json:"status"`
		}
		if json.Unmarshal(event.Data, &data) != nil {
			return s.refresh(ctx, c, address, terminals)
		}
		appChanged := (current.Status == nil) != (data.Status == nil) ||
			(current.Status != nil && data.Status != nil && current.Status.App != data.Status.App)
		current.Status = data.Status
		if data.Reported != nil {
			current.Reported = *data.Reported
		}
		terminals[address] = current
		if appChanged {
			// A program started or exited: the foreground changed with it.
			return s.refresh(ctx, c, address, terminals)
		}
		return true, nil
	case "turn":
		var data struct {
			Turn uint64 `json:"turn"`
		}
		if !known || json.Unmarshal(event.Data, &data) != nil {
			return s.refresh(ctx, c, address, terminals)
		}
		current.Turn = data.Turn
		terminals[address] = current
		return true, nil
	case "labels":
		var data struct {
			Labels map[string]string `json:"labels"`
		}
		if !known || json.Unmarshal(event.Data, &data) != nil {
			return s.refresh(ctx, c, address, terminals)
		}
		current.Labels = data.Labels
		terminals[address] = current
		return false, nil
	}
	// created, lost, restarted, keep, finished, title and anything newer:
	// ask the core for the terminal's current facts.
	return s.refresh(ctx, c, address, terminals)
}

func (s *Source) refresh(ctx context.Context, c *conn, address string, terminals map[string]Terminal) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var t Terminal
	err := c.call(ctx, "terminal.get", map[string]any{"terminal": address}, &t)
	var rpcErr *RPCError
	switch {
	case err == nil:
		terminals[address] = t
		return true, nil
	case errors.As(err, &rpcErr):
		_, existed := terminals[address]
		delete(terminals, address)
		return existed, nil
	default:
		return false, fmt.Errorf("terminal.get %s: %w", address, err)
	}
}

// build converts the terminal map into the adapter's agents, sorted by address.
func (s *Source) build(ctx context.Context, coreID string, terminals map[string]Terminal) []herdr.Agent {
	addresses := make([]string, 0, len(terminals))
	for address, t := range terminals {
		if t.ReportsStatus() {
			addresses = append(addresses, address)
		}
	}
	sort.Strings(addresses)
	agents := make([]herdr.Agent, 0, len(addresses))
	live := make(map[string]struct{}, len(addresses))
	for _, address := range addresses {
		agents = append(agents, s.agent(ctx, coreID, terminals[address]))
		live[address] = struct{}{}
	}
	s.cacheMu.Lock()
	for address := range s.remote {
		if _, ok := live[address]; !ok {
			delete(s.remote, address)
		}
	}
	s.cacheMu.Unlock()
	return agents
}

func (s *Source) agent(ctx context.Context, coreID string, t Terminal) herdr.Agent {
	provider := Provider(t.Status.App)
	machine := machineOf(t.Address)
	res := s.resolve(ctx, t, provider)
	agent := herdr.Agent{
		PaneID: t.Address, TerminalID: t.Address, CoreID: coreID, Machine: machine,
		Agent: provider, AgentStatus: NormalizeState(t.Status.State),
		StatusMsg: strings.TrimSpace(t.Status.Msg), Turn: t.Turn, Cwd: t.Cwd,
		Title: firstNonblank(t.Status.Title, t.Title), NativeID: res.NativeID,
		NativePending: res.Pending, Remote: machine != "",
	}
	if t.Name != nil {
		agent.Name = *t.Name
	}
	if t.Status.Kind != nil {
		agent.StatusKind = *t.Status.Kind
	}
	if t.Foreground != nil {
		agent.ForegroundCwd = t.Foreground.Cwd
	}
	switch {
	case res.NativeID == "" || machine != "":
	case res.Path != "":
		agent.AgentSession = &herdr.SessionRef{Source: "hc", Agent: provider, Kind: "path", Value: res.Path}
	case provider == "claude":
		agent.AgentSession = &herdr.SessionRef{Source: "hc", Agent: provider, Kind: "id", Value: res.NativeID}
	}
	return agent
}

func (s *Source) resolve(ctx context.Context, t Terminal, provider string) Resolution {
	if machineOf(t.Address) == "" {
		return s.resolver.Resolve(ctx, t, provider)
	}
	// Remote resolution costs an RPC per file: cache it, retrying misses with
	// backoff and refreshing hits after a TTL.
	key := provider
	if t.Foreground != nil {
		key += fmt.Sprintf("|%d|%s", t.Foreground.PID, strings.Join(t.Foreground.Argv, "\x00"))
	}
	s.cacheMu.Lock()
	entry, ok := s.remote[t.Address]
	s.cacheMu.Unlock()
	wait := remoteTTL
	if ok && entry.res.NativeID == "" {
		wait = min(time.Duration(1<<min(entry.tries, 5))*time.Second, time.Minute)
	}
	if ok && entry.key == key && time.Since(entry.at) < wait {
		return entry.res
	}
	res := s.resolver.Resolve(ctx, t, provider)
	tries := 0
	if ok && entry.key == key && res.NativeID == "" {
		tries = entry.tries + 1
	}
	s.cacheMu.Lock()
	s.remote[t.Address] = cached{key: key, res: res, at: time.Now(), tries: tries}
	s.cacheMu.Unlock()
	return res
}

func firstNonblank(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

// GetAgent re-reads one terminal and converts it, failing with ErrRejected when
// it is gone or no longer reports status.
func (s *Source) GetAgent(ctx context.Context, address string) (herdr.Agent, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var t Terminal
	if err := s.client.Call(ctx, "terminal.get", map[string]any{"terminal": address}, &t, true); err != nil {
		return herdr.Agent{}, err
	}
	if !t.ReportsStatus() {
		return herdr.Agent{}, fmt.Errorf("%w: terminal %s is not a live status-reporting agent", herdr.ErrRejected, address)
	}
	coreID, err := s.client.CoreID(ctx)
	if err != nil {
		return herdr.Agent{}, err
	}
	return s.agent(ctx, coreID, t), nil
}

// Prompt pastes text and presses Enter with terminal.send. hc waits for unsent
// drafts and refuses blocked terminals, which surfaces as ErrRejected.
func (s *Source) Prompt(ctx context.Context, address, text string) error {
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	return s.client.Call(ctx, "terminal.send", map[string]any{"terminal": address, "text": text}, nil, false)
}

// Interrupt calls terminal.interrupt, which sends the harness's stop key.
func (s *Source) Interrupt(ctx context.Context, address string) error {
	ctx, cancel := context.WithTimeout(ctx, interruptTimeout)
	defer cancel()
	return s.client.Call(ctx, "terminal.interrupt", map[string]any{"terminal": address}, nil, false)
}

// Read returns the terminal's screen text.
func (s *Source) Read(ctx context.Context, address string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	var result struct {
		Text string `json:"text"`
	}
	if err := s.client.Call(ctx, "terminal.read", map[string]any{"terminal": address}, &result, true); err != nil {
		return "", err
	}
	return result.Text, nil
}
