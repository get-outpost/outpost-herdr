package adapter

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/get-outpost/outpost-go"
	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

// DefaultSessionGracePeriod allows native integrations to attach a session ref.
const DefaultSessionGracePeriod = 10 * time.Second

// Adapter translates authoritative herdr snapshots and executes commands for
// sessions currently present in those snapshots. PreviouslyLive seeds recovery
// from the daemon's durable record; current routing state remains in memory.
type Adapter struct {
	source    herdr.Source
	sink      Sink
	namespace string
	running   atomic.Bool

	// SessionGracePeriod delays agents without a native id/path reference until
	// this duration elapses or a known status arrives. Set before Run; zero
	// disables the delay. New defaults to ten seconds.
	SessionGracePeriod time.Duration

	// PreviouslyLive is the persisted live session set captured before startup.
	// The first snapshot ends absent IDs and updates current agent metadata.
	// Set before Run; IDs should be unique and nonempty.
	PreviouslyLive []string

	// DeliveryAdapter makes this adapter the delivery adapter for every started
	// session it can reach: it publishes session.attached once a session has
	// started and session.detached on clean shutdown (leaving the session alive).
	// Set before Run.
	DeliveryAdapter bool

	// Logger receives non-fatal command rejections. Defaults to slog.Default().
	Logger *slog.Logger

	// MessageDelivered observes command.message only after Prompt is admitted.
	// The daemon uses it for native-transcript-aware conversation fallback.
	// It must not block on disk/network I/O; set before Run.
	MessageDelivered func(context.Context, herdr.Agent, Command) error
}

// New constructs an adapter. namespace must be a stable, nonblank identifier for
// this herdr installation, so fallback identities do not collide across devices.
// Invalid configuration is reported by Run before any I/O.
func New(source herdr.Source, sink Sink, namespace string) *Adapter {
	return &Adapter{source: source, sink: sink, namespace: namespace, SessionGracePeriod: DefaultSessionGracePeriod}
}

// SessionID preserves a nonblank agent_session kind=id value byte-for-byte,
// allowing native hook events and herdr events to address the same session.
// A resolved NativeID (Claude's session_id, Pi's session UUID) wins over every
// fallback. Without one, an hc terminal gets "hc:<core_id>:<address>". Legacy
// agents without a core ID get "herdr:" plus a SHA-256 digest of length-prefixed
// fields: namespace, "path", source, reference agent, path for kind=path; or
// namespace, "terminal", agent kind, terminal ID; or namespace, "pane", agent
// kind, pane ID. Paths are not cleaned or resolved.
func SessionID(namespace string, agent herdr.Agent) (string, error) {
	if strings.TrimSpace(namespace) == "" {
		return "", errors.New("adapter namespace must not be blank")
	}
	if strings.TrimSpace(agent.NativeID) != "" {
		return agent.NativeID, nil
	}
	if ref := agent.AgentSession; ref != nil && strings.TrimSpace(ref.Value) != "" {
		switch ref.Kind {
		case "id":
			return ref.Value, nil
		case "path":
			return fallbackID(namespace, "path", ref.Source, ref.Agent, ref.Value), nil
		}
	}
	if agent.CoreID != "" && agent.TerminalID != "" {
		return "hc:" + agent.CoreID + ":" + agent.TerminalID, nil
	}
	if agent.TerminalID != "" {
		return fallbackID(namespace, "terminal", agent.Agent, agent.TerminalID), nil
	}
	if agent.PaneID != "" {
		return fallbackID(namespace, "pane", agent.Agent, agent.PaneID), nil
	}
	return "", errors.New("agent has no native session, path, terminal, or pane identity")
}

func fallbackID(parts ...string) string {
	hash := sha256.New()
	var size [8]byte
	for _, part := range parts {
		binary.BigEndian.PutUint64(size[:], uint64(len(part)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write([]byte(part))
	}
	return "herdr:" + hex.EncodeToString(hash.Sum(nil))
}

type snapshotRequest struct {
	snapshot herdr.Snapshot
	result   chan error
}

type session struct {
	agents     []herdr.Agent
	status     string
	started    bool
	attached   bool
	startAfter time.Time
	lastText   string
}

type runner struct {
	adapter      *Adapter
	sessions     map[string]session
	previousLive map[string]struct{}
	held         []Command
}

// Run watches snapshots and commands until cancellation or an error. Commands
// remain queued until the first snapshot establishes local session ownership.
// Reconciliation and execution share one consumer, so that local ownership
// cannot change halfway through a command. Every executable command revalidates
// its target with GetAgent. Command errors are returned with their ID. Commands
// are never retried, except messages that a blocked agent refused before anything
// was typed; those are held (see held.go). Unsupported, foreign, approval, and
// encrypted commands are ignored. Concurrent Run calls are rejected; each later
// Run starts fresh.
func (a *Adapter) Run(ctx context.Context) error {
	if strings.TrimSpace(a.namespace) == "" {
		return errors.New("adapter namespace must not be blank")
	}
	if a.source == nil || a.sink == nil {
		return errors.New("adapter requires a source and a sink")
	}
	if a.SessionGracePeriod < 0 {
		return errors.New("session grace period must not be negative")
	}
	if !a.running.CompareAndSwap(false, true) {
		return errors.New("adapter is already running")
	}
	defer a.running.Store(false)

	runCtx, cancel := context.WithCancel(ctx)
	requests := make(chan snapshotRequest)
	watchDone := make(chan struct{})
	var watchErr error
	go func() {
		defer close(watchDone)
		watchErr = a.source.Watch(runCtx, func(snapshot herdr.Snapshot) error {
			request := snapshotRequest{snapshot: snapshot, result: make(chan error, 1)}
			select {
			case requests <- request:
			case <-runCtx.Done():
				return runCtx.Err()
			}
			select {
			case err := <-request.result:
				return err
			case <-runCtx.Done():
				return runCtx.Err()
			}
		})
	}()
	defer func() {
		cancel()
		<-watchDone
	}()

	if a.Logger == nil {
		a.Logger = slog.Default()
	}
	r := runner{adapter: a, sessions: make(map[string]session)}
	// A clean release detaches every session this adapter delivers for, leaving
	// the sessions alive so a restarted daemon can attach again. A crash cannot
	// detach; the server expires the attachment after the device goes inactive.
	defer func() {
		if ctx.Err() == nil {
			return
		}
		r.abandonHeld(context.WithoutCancel(ctx))
		if a.DeliveryAdapter {
			r.detachAll(context.WithoutCancel(ctx))
		}
	}()
	if len(a.PreviouslyLive) > 0 {
		r.previousLive = make(map[string]struct{}, len(a.PreviouslyLive))
		for _, id := range a.PreviouslyLive {
			r.previousLive[id] = struct{}{}
		}
	}
	var latest herdr.Snapshot
	var startTimer *time.Timer
	var starts <-chan time.Time
	defer func() {
		if startTimer != nil {
			startTimer.Stop()
		}
	}()
	resetStartTimer := func() {
		deadline := r.nextStart()
		if deadline.IsZero() {
			if startTimer != nil {
				startTimer.Stop()
			}
			starts = nil
			return
		}
		if startTimer == nil {
			startTimer = time.NewTimer(time.Until(deadline))
		} else {
			startTimer.Reset(time.Until(deadline))
		}
		starts = startTimer.C
	}
	var commands <-chan Command
	initialized := false
	var retryHeld <-chan time.Time
	for {
		if len(r.held) > 0 && retryHeld == nil {
			retryHeld = time.After(heldRetryInterval)
		}
		select {
		case <-runCtx.Done():
			return runCtx.Err()
		case <-watchDone:
			return watchErr
		case request := <-requests:
			err := r.reconcile(runCtx, request.snapshot)
			request.result <- err
			if err != nil {
				return err
			}
			latest = request.snapshot
			resetStartTimer()
			if !initialized {
				commands = a.sink.Commands()
				initialized = true
			}
			if err := r.flushHeld(runCtx); err != nil {
				return err
			}
		case <-retryHeld:
			retryHeld = nil
			if err := r.flushHeld(runCtx); err != nil {
				return err
			}
		case <-starts:
			if err := r.reconcile(runCtx, latest); err != nil {
				return err
			}
			resetStartTimer()
		case command, ok := <-commands:
			if !ok {
				commands = nil
				continue
			}
			if err := r.accept(runCtx, command); err != nil {
				return err
			}
		}
	}
}

func (r *runner) reconcile(ctx context.Context, snapshot herdr.Snapshot) error {
	next := make(map[string]session)
	now := time.Now()
	for _, agent := range snapshot.Agents {
		if strings.TrimSpace(agent.Agent) == "" {
			continue
		}
		if agent.PaneID == "" {
			return errors.New("snapshot contains an agent without a pane ID")
		}
		id, err := SessionID(r.adapter.namespace, agent)
		if err != nil {
			return fmt.Errorf("session identity for pane %q: %w", agent.PaneID, err)
		}
		current := next[id]
		current.agents = append(current.agents, agent)
		next[id] = current
	}
	for id, current := range next {
		sort.Slice(current.agents, func(i, j int) bool {
			return current.agents[i].PaneID < current.agents[j].PaneID
		})
		next[id] = current
	}
	// Wait for an authoritative snapshot before declaring an offline exit.
	// Current IDs include grace-pending agents, not just published starts.
	if len(r.previousLive) > 0 {
		for _, id := range r.adapter.PreviouslyLive {
			if _, restoring := r.previousLive[id]; restoring {
				if _, present := next[id]; !present {
					if err := r.publish(ctx, outpost.SessionEnded, id, nil); err != nil {
						return err
					}
				}
			}
		}
	}

	for _, id := range sortedSessionIDs(r.sessions) {
		if previous := r.sessions[id]; previous.started {
			if _, exists := next[id]; !exists {
				kind := outpost.SessionEnded
				if promotedToNative(previous, next) {
					kind = outpost.SessionDeleted
				}
				if err := r.publish(ctx, kind, id, nil); err != nil {
					return err
				}
			}
		}
	}
	for _, id := range sortedSessionIDs(next) {
		current := next[id]
		previous, exists := r.sessions[id]
		agent := current.agents[0]
		current.started, current.startAfter = previous.started, previous.startAfter
		current.attached, current.lastText = previous.attached, previous.lastText
		if !exists {
			current.startAfter = now.Add(r.adapter.SessionGracePeriod)
		}
		_, previouslyPublished := r.previousLive[id]
		// A harness with a native-ID resolver that has not resolved yet waits out
		// the grace period even when it reports a status.
		awaiting := status(agent.AgentStatus) == "" || agent.NativePending
		if !current.started && !previouslyPublished && !hasSessionRef(agent) && awaiting && now.Before(current.startAfter) {
			next[id] = current
			continue
		}
		current.status = status(agent.AgentStatus)
		if current.status == "" {
			current.status = previous.status
		}
		if !current.started {
			payload := map[string]any{
				"cwd":   firstNonblank(agent.ForegroundCwd, agent.Cwd),
				"title": firstNonblank(agent.Name, agent.Title, agent.TerminalTitleStripped, agent.TerminalTitle, agent.DisplayAgent, agent.Agent),
			}
			kind := outpost.SessionStarted
			if previouslyPublished {
				kind = outpost.SessionUpdated
				if current.status != "" {
					payload["status"] = current.status
				}
			} else {
				payload["provider"] = agent.Agent
			}
			if err := r.publish(ctx, kind, id, payload); err != nil {
				return err
			}
			current.started = true
		}
		if !previouslyPublished && current.status != "" && current.status != previous.status {
			if err := r.publish(ctx, outpost.SessionUpdated, id, map[string]any{"status": current.status}); err != nil {
				return err
			}
		}
		if exists && previous.started {
			if err := r.fallbackMessage(ctx, id, previous, &current); err != nil {
				return err
			}
		}
		if r.adapter.DeliveryAdapter && current.started && !current.attached {
			if err := r.publish(ctx, outpost.SessionAttached, id, nil); err != nil {
				return err
			}
			current.attached = true
		}
		next[id] = current
	}
	r.sessions = next
	r.previousLive = nil
	return nil
}

func (r *runner) detachAll(ctx context.Context) {
	for _, id := range sortedSessionIDs(r.sessions) {
		current := r.sessions[id]
		if !current.attached {
			continue
		}
		// Shutdown is best effort: a closed sink only means the relay is gone.
		_ = r.publish(ctx, outpost.SessionDetached, id, nil)
		current.attached = false
		r.sessions[id] = current
	}
}

func hasSessionRef(agent herdr.Agent) bool {
	if strings.TrimSpace(agent.NativeID) != "" {
		return true
	}
	ref := agent.AgentSession
	return ref != nil && (ref.Kind == "id" || ref.Kind == "path") && strings.TrimSpace(ref.Value) != ""
}

func hasNativeID(agent herdr.Agent) bool {
	if strings.TrimSpace(agent.NativeID) != "" {
		return true
	}
	return hasSessionRef(agent) && agent.AgentSession.Kind == "id"
}

// Promotion must follow the same local occupant, not just reuse its pane ID.
// A terminal ID survives pane moves; without one, the pane is our only locator.
func promotedToNative(previous session, next map[string]session) bool {
	for _, before := range previous.agents {
		if hasNativeID(before) {
			continue
		}
		for _, current := range next {
			for _, after := range current.agents {
				if !hasNativeID(after) || before.Agent != after.Agent {
					continue
				}
				if before.TerminalID != "" {
					if before.TerminalID == after.TerminalID {
						return true
					}
				} else if before.PaneID == after.PaneID {
					return true
				}
			}
		}
	}
	return false
}

func (r *runner) nextStart() time.Time {
	var earliest time.Time
	for _, current := range r.sessions {
		if !current.started && (earliest.IsZero() || current.startAfter.Before(earliest)) {
			earliest = current.startAfter
		}
	}
	return earliest
}

func (r *runner) publish(ctx context.Context, kind, id string, payload map[string]any) error {
	if err := r.adapter.sink.Publish(ctx, Event{Type: kind, SessionID: id, Payload: payload}); err != nil {
		return fmt.Errorf("publish %s for session %q: %w", kind, id, err)
	}
	return nil
}

func sortedSessionIDs(sessions map[string]session) []string {
	ids := make([]string, 0, len(sessions))
	for id := range sessions {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func status(value string) string {
	switch value {
	case outpost.StatusWorking, outpost.StatusIdle, outpost.StatusBlocked:
		return value
	case outpost.StatusDone:
		return outpost.StatusIdle
	default:
		return ""
	}
}

func firstNonblank(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

func (r *runner) execute(ctx context.Context, command Command) error {
	if command.Enc != "" {
		return nil
	}
	if command.Type != outpost.CommandMessage && command.Type != outpost.CommandInterrupt {
		return nil
	}
	owned, exists := r.sessions[command.SessionID]
	if !exists || !owned.started {
		return nil
	}
	var text string
	if command.Type == outpost.CommandMessage {
		var ok bool
		text, ok = command.Payload["text"].(string)
		if !ok || strings.TrimSpace(text) == "" {
			return errors.New("message text must be a nonblank string")
		}
	}

	// A native session can be visible in more than one pane. The sorted first
	// pane is the only target, and a failed revalidation never falls through to
	// a second pane or retries a potentially already-delivered prompt.
	target := owned.agents[0]
	live, err := r.adapter.source.GetAgent(ctx, target.PaneID)
	if err != nil {
		return fmt.Errorf("revalidate pane %q: %w", target.PaneID, err)
	}
	id, err := SessionID(r.adapter.namespace, live)
	if err != nil {
		return fmt.Errorf("revalidate pane %q: %w", target.PaneID, err)
	}
	if live.PaneID != target.PaneID || live.Agent != target.Agent || live.TerminalID != target.TerminalID || id != command.SessionID {
		return targetChangedError{pane: target.PaneID, session: command.SessionID}
	}
	if command.Type == outpost.CommandMessage {
		if err := r.adapter.source.Prompt(ctx, target.PaneID, text); err != nil {
			return fmt.Errorf("prompt pane %q: %w", target.PaneID, err)
		}
		if r.adapter.MessageDelivered != nil {
			if err := r.adapter.MessageDelivered(ctx, live, command); err != nil {
				return fmt.Errorf("record admitted message for pane %q: %w", target.PaneID, err)
			}
		}
		return nil
	}
	if err := r.adapter.source.Interrupt(ctx, target.PaneID); err != nil {
		return fmt.Errorf("interrupt pane %q: %w", target.PaneID, err)
	}
	return nil
}
