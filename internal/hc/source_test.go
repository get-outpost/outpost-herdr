package hc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

type watched struct {
	snapshots chan herdr.Snapshot
	cancel    context.CancelFunc
	done      chan error
}

func watch(t *testing.T, source *Source) *watched {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	w := &watched{snapshots: make(chan herdr.Snapshot, 64), cancel: cancel, done: make(chan error, 1)}
	go func() {
		w.done <- source.Watch(ctx, func(snapshot herdr.Snapshot) error {
			w.snapshots <- snapshot
			return nil
		})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-w.done:
		case <-time.After(3 * time.Second):
			t.Error("Watch did not stop")
		}
		source.Close()
	})
	return w
}

func (w *watched) next(t *testing.T) herdr.Snapshot {
	t.Helper()
	select {
	case snapshot := <-w.snapshots:
		return snapshot
	case <-time.After(3 * time.Second):
		t.Fatal("no snapshot")
		return herdr.Snapshot{}
	}
}

func (w *watched) nothing(t *testing.T) {
	t.Helper()
	select {
	case snapshot := <-w.snapshots:
		t.Fatalf("unexpected snapshot %#v", snapshot)
	case <-time.After(150 * time.Millisecond):
	}
}

func isolated(t *testing.T) {
	t.Helper()
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_STATE_HOME", filepath.Join(os.Getenv("HOME"), "state"))
	t.Setenv("HC_SESSION", "")
}

func TestSnapshotKeepsOnlyReportingAgentsAndMapsStatus(t *testing.T) {
	isolated(t)
	shell := Terminal{Address: "t1", State: "live", Cwd: "/tmp"}
	finished := agentTerminal("t2", "claude-code", "idle")
	finished.State = "finished"
	exited := agentTerminal("t3", "codex", "idle")
	exited.Status = nil // reported once, silent now
	core := newFakeCore(t, shell, finished, exited,
		agentTerminal("t4", "claude-code", "done"),
		agentTerminal("t5", "codex", "error"),
		agentTerminal("t6", "opencode", "working"),
		agentTerminal("t7", "antigravity", "mystery"),
		agentTerminal("box/t8", "pi", "blocked"))
	w := watch(t, NewSource(core, Options{}))
	got := map[string][3]string{}
	for _, agent := range w.next(t).Agents {
		got[agent.TerminalID] = [3]string{agent.Agent, agent.AgentStatus, agent.CoreID}
	}
	want := map[string][3]string{
		"t4": {"claude", "idle", "core-1"}, "t5": {"codex", "blocked", "core-1"},
		"t6": {"opencode", "working", "core-1"}, "t7": {"antigravity", "", "core-1"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("agents = %v, want %v", got, want)
	}
}

func TestEventsFoldInOrderAndIgnoreStaleSequence(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "codex", "idle"))
	w := watch(t, NewSource(core, Options{}))
	if status := w.next(t).Agents[0].AgentStatus; status != "idle" {
		t.Fatal(status)
	}
	// Wait for the subscription before pushing events.
	waitFor(t, func() bool { return core.subscribeCount() == 1 })
	core.event("t1", "status", map[string]any{"reported": true, "status": map[string]any{"app": "codex", "state": "working"}})
	if status := w.next(t).Agents[0].AgentStatus; status != "working" {
		t.Fatalf("status = %q", status)
	}
	core.notify("event", map[string]any{"seq": 1, "terminal": "t1", "type": "status", "data": map[string]any{"status": map[string]any{"app": "codex", "state": "idle"}}})
	core.notify("heartbeat", map[string]any{"seq": 5})
	w.nothing(t)
	core.event("t1", "turn", map[string]any{"state": "idle", "turn": 7})
	if turn := w.next(t).Agents[0].Turn; turn != 7 {
		t.Fatalf("turn = %d", turn)
	}
	// A label change never reaches the adapter.
	core.event("t1", "labels", map[string]any{"labels": map[string]string{"herdr.seen": "9"}})
	w.nothing(t)
}

func TestStructuralEventsRefreshTheTerminal(t *testing.T) {
	isolated(t)
	core := newFakeCore(t)
	w := watch(t, NewSource(core, Options{}))
	if len(w.next(t).Agents) != 0 {
		t.Fatal("expected an empty first snapshot")
	}
	waitFor(t, func() bool { return core.subscribeCount() == 1 })
	core.set(agentTerminal("t9", "pi", "idle"))
	core.event("t9", "created", map[string]any{})
	if agents := w.next(t).Agents; len(agents) != 1 || agents[0].TerminalID != "t9" {
		t.Fatalf("created terminal missing: %#v", agents)
	}
	core.remove("t9")
	core.event("t9", "removed", map[string]any{})
	if agents := w.next(t).Agents; len(agents) != 0 {
		t.Fatalf("removed terminal still present: %#v", agents)
	}
}

func TestMissedNoticeAndLostStreamResubscribeWithFreshSnapshot(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "codex", "idle"))
	w := watch(t, NewSource(core, Options{}))
	w.next(t)
	waitFor(t, func() bool { return core.subscribeCount() == 1 })

	core.set(agentTerminal("t1", "codex", "working"))
	core.notify("missed", map[string]any{})
	if status := w.next(t).Agents[0].AgentStatus; status != "working" {
		t.Fatalf("snapshot after missed = %q", status)
	}
	if core.subscribeCount() != 2 {
		t.Fatalf("subscriptions = %d, want 2", core.subscribeCount())
	}

	core.set(agentTerminal("t1", "codex", "idle"))
	core.dropSubscribers()
	if status := w.next(t).Agents[0].AgentStatus; status != "idle" {
		t.Fatalf("snapshot after lost stream = %q", status)
	}
	if core.subscribeCount() != 3 {
		t.Fatalf("subscriptions = %d, want 3", core.subscribeCount())
	}
}

func TestMissedNoticeCarryingSnapshotReplacesState(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "codex", "idle"))
	w := watch(t, NewSource(core, Options{}))
	w.next(t)
	waitFor(t, func() bool { return core.subscribeCount() == 1 })
	core.notify("missed", map[string]any{"seq": 500, "terminals": []Terminal{agentTerminal("t2", "pi", "working")}})
	agents := w.next(t).Agents
	if len(agents) != 1 || agents[0].TerminalID != "t2" || core.subscribeCount() != 1 {
		t.Fatalf("embedded snapshot not applied: %#v", agents)
	}
	// Events at or below the snapshot's seq are stale.
	core.notify("event", map[string]any{"seq": 400, "terminal": "t2", "type": "status", "data": map[string]any{"status": map[string]any{"app": "pi", "state": "idle"}}})
	w.nothing(t)
}

func TestControlsUseTerminalRPCs(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t2", "claude-code", "idle"), Terminal{Address: "t1", State: "live"})
	source := NewSource(core, Options{})
	t.Cleanup(source.Close)
	ctx := context.Background()
	if err := source.Prompt(ctx, "t2", "  keep  "); err != nil {
		t.Fatal(err)
	}
	if err := source.Interrupt(ctx, "t2"); err != nil {
		t.Fatal(err)
	}
	if text, err := source.Read(ctx, "t2"); err != nil || text != "screen text" {
		t.Fatalf("Read = %q, %v", text, err)
	}
	agent, err := source.GetAgent(ctx, "t2")
	if err != nil || agent.Agent != "claude" {
		t.Fatalf("GetAgent = %#v, %v", agent, err)
	}
	if _, err := source.GetAgent(ctx, "box/t2"); !errors.Is(err, herdr.ErrRejected) {
		t.Fatalf("remote terminal must be rejected: %v", err)
	}
	if _, err := source.GetAgent(ctx, "t1"); !errors.Is(err, herdr.ErrRejected) {
		t.Fatalf("plain shell must not be an agent: %v", err)
	}
	send := core.callsTo("terminal.send")
	if len(send) != 1 || send[0].Params["terminal"] != "t2" || send[0].Params["text"] != "  keep  " {
		t.Fatalf("terminal.send = %#v", send)
	}
	if got := core.callsTo("terminal.interrupt"); len(got) != 1 || got[0].Params["terminal"] != "t2" {
		t.Fatalf("terminal.interrupt = %#v", got)
	}
}

func TestRPCApplicationErrorsAreRejectionsAndSendIsNeverReplayed(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "claude-code", "blocked"))
	core.errors["terminal.send"] = "blocked"
	source := NewSource(core, Options{})
	t.Cleanup(source.Close)
	err := source.Prompt(context.Background(), "t1", "hi")
	var rpc *RPCError
	if !errors.As(err, &rpc) || rpc.Kind != "blocked" || !errors.Is(err, herdr.ErrRejected) || !errors.Is(err, herdr.ErrBlocked) {
		t.Fatalf("Prompt error = %v", err)
	}
	if n := len(core.callsTo("terminal.send")); n != 1 {
		t.Fatalf("terminal.send attempts = %d", n)
	}
}

func TestClaudeResolutionLocalPIDFileResumeAndWrapper(t *testing.T) {
	isolated(t)
	home := os.Getenv("HOME")
	sessions := filepath.Join(home, ".claude", "sessions")
	if err := os.MkdirAll(sessions, 0o700); err != nil {
		t.Fatal(err)
	}
	write := func(pid, id string) {
		body := `{"pid":` + pid + `,"sessionId":"` + id + `"}`
		if err := os.WriteFile(filepath.Join(sessions, pid+".json"), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("4242", "pid-file-session")
	write("9001", "wrapped-session")
	write("7", "mismatched")
	os.WriteFile(filepath.Join(sessions, "8.json"), []byte(`{"pid":9,"sessionId":"wrong-pid"}`), 0o600)

	r := newResolver()
	r.processes = func() map[int]int { return map[int]int{9001: 5000, 5000: 1} }
	withPID := agentTerminal("t1", "claude-code", "idle")
	if got := r.Resolve(withPID, "claude"); got.NativeID != "pid-file-session" {
		t.Fatalf("pid file resolution = %#v", got)
	}
	resume := agentTerminal("t2", "claude-code", "idle")
	resume.Foreground = &Foreground{PID: 31337, Argv: []string{"claude", "--resume", "39e043c6-e6fb-4064-880c-c1f805f4bfeb"}}
	if got := r.Resolve(resume, "claude"); got.NativeID != "39e043c6-e6fb-4064-880c-c1f805f4bfeb" {
		t.Fatalf("--resume resolution = %#v", got)
	}
	wrapper := agentTerminal("t3", "claude-code", "idle")
	wrapper.Foreground = &Foreground{PID: 5000, Name: "fish", Argv: []string{"fish", "-lic", "command claude"}}
	if got := r.Resolve(wrapper, "claude"); got.NativeID != "wrapped-session" {
		t.Fatalf("wrapper descendant resolution = %#v", got)
	}
	mismatch := agentTerminal("t4", "claude-code", "idle")
	mismatch.Foreground = &Foreground{PID: 8, Argv: []string{"claude"}}
	if got := r.Resolve(mismatch, "claude"); got.NativeID != "" || !got.Pending {
		t.Fatalf("a pid file for another pid must not resolve: %#v", got)
	}
}

func TestPiResolutionFromResumeRecords(t *testing.T) {
	isolated(t)
	home := os.Getenv("HOME")
	state := filepath.Join(os.Getenv("XDG_STATE_HOME"), "herdr-core", "default")
	if err := os.MkdirAll(state, 0o700); err != nil {
		t.Fatal(err)
	}
	terminals := `{"terminals":{"881":{"address":"t1","resume":{"words":{
		"10":{"time":5,"record":{"argv":["pi","--session","old-uuid"]}},
		"11":{"time":9,"record":{"argv":["pi","--session","new-uuid"]}},
		"12":{"time":99,"record":null}}}},
	 "882":{"address":"t2","resume":{"words":{}}}}}`
	if err := os.WriteFile(filepath.Join(state, "terminals.json"), []byte(terminals), 0o600); err != nil {
		t.Fatal(err)
	}
	project := filepath.Join(home, ".pi", "agent", "sessions", "--proj--")
	os.MkdirAll(project, 0o700)
	file := filepath.Join(project, "2026-12-19T15-49-07-442Z_new-uuid.jsonl")
	os.WriteFile(file, []byte("{}\n"), 0o600)

	r := newResolver()
	pi := agentTerminal("t1", "pi", "idle")
	got := r.Resolve(pi, "pi")
	if got.NativeID != "new-uuid" || got.Path != file {
		t.Fatalf("pi resolution = %#v", got)
	}
	if got := r.Resolve(agentTerminal("t2", "pi", "idle"), "pi"); got.NativeID != "" || !got.Pending {
		t.Fatalf("terminal without a record must stay pending: %#v", got)
	}
	if got := r.Resolve(agentTerminal("t1", "codex", "idle"), "codex"); got != (Resolution{}) {
		t.Fatalf("codex has no resolver: %#v", got)
	}
}

func TestRemoteTerminalsAndEventsAreIgnored(t *testing.T) {
	isolated(t)
	remote := agentTerminal("box/t2", "claude-code", "idle")
	core := newFakeCore(t, remote, agentTerminal("t1", "pi", "idle"))
	w := watch(t, NewSource(core, Options{}))
	agents := w.next(t).Agents
	if len(agents) != 1 || agents[0].TerminalID != "t1" {
		t.Fatalf("expected only local terminal, got %#v", agents)
	}
	waitFor(t, func() bool { return core.subscribeCount() == 1 })
	core.event("box/t2", "status", map[string]any{"reported": true, "status": map[string]any{"app": "claude-code", "state": "working"}})
	core.event("box/t3", "created", map[string]any{})
	w.nothing(t)
	if n := len(core.callsTo("terminal.get")); n != 0 {
		t.Fatalf("unexpected terminal.get for remote address: %d", n)
	}
}

func TestUnresolvedClaudeIsPendingAndLocalAgentCarriesTranscriptRef(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "claude-code", "working"))
	source := NewSource(core, Options{})
	t.Cleanup(source.Close)
	agent, err := source.GetAgent(context.Background(), "t1")
	if err != nil || agent.NativeID != "" || !agent.NativePending || agent.AgentSession != nil {
		t.Fatalf("pending claude = %#v, %v", agent, err)
	}
	sessions := filepath.Join(os.Getenv("HOME"), ".claude", "sessions")
	os.MkdirAll(sessions, 0o700)
	os.WriteFile(filepath.Join(sessions, "4242.json"), []byte(`{"pid":4242,"sessionId":"abc-123"}`), 0o600)
	agent, _ = source.GetAgent(context.Background(), "t1")
	want := &herdr.SessionRef{Source: "hc", Agent: "claude", Kind: "id", Value: "abc-123"}
	if agent.NativeID != "abc-123" || agent.NativePending || !reflect.DeepEqual(agent.AgentSession, want) {
		t.Fatalf("resolved claude = %#v", agent)
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestTitleEventRefreshesWithoutLosingTheStream(t *testing.T) {
	isolated(t)
	core := newFakeCore(t, agentTerminal("t1", "pi", "idle"))
	w := watch(t, NewSource(core, Options{}))
	w.next(t)
	renamed := agentTerminal("t1", "pi", "working")
	renamed.Title = "Renamed"
	core.set(renamed)
	core.event("t1", "title", map[string]any{"title": "Renamed"})
	if agents := w.next(t).Agents; len(agents) != 1 || agents[0].Title != "Renamed" || agents[0].AgentStatus != "working" {
		t.Fatalf("title refresh = %#v", agents)
	}
	if n := core.subscribeCount(); n != 1 {
		t.Fatalf("title event caused a resubscribe: %d subscriptions", n)
	}
}

func TestInterruptRepeatsOnlyAnIneffectiveEsc(t *testing.T) {
	for name, test := range map[string]struct {
		outcomes []string
		key      string
		presses  int
		rejected bool
	}{
		"first esc works":          {presses: 1},
		"esc left vim insert mode": {outcomes: []string{"still_working"}, presses: 2},
		"esc never works":          {outcomes: []string{"still_working", "still_working"}, presses: 2, rejected: true},
		"ctrl+c is not repeated":   {outcomes: []string{"still_working"}, key: "ctrl+c", presses: 1, rejected: true},
		"unknown is not repeated":  {outcomes: []string{"unknown"}, presses: 1},
	} {
		t.Run(name, func(t *testing.T) {
			isolated(t)
			core := newFakeCore(t, agentTerminal("t1", "claude-code", "working"))
			core.outcomes, core.stopKey = test.outcomes, test.key
			source := NewSource(core, Options{})
			t.Cleanup(source.Close)
			err := source.Interrupt(context.Background(), "t1")
			if errors.Is(err, herdr.ErrRejected) != test.rejected || (err != nil) != test.rejected {
				t.Fatalf("Interrupt error = %v", err)
			}
			if n := len(core.callsTo("terminal.interrupt")); n != test.presses {
				t.Fatalf("stop key presses = %d, want %d", n, test.presses)
			}
		})
	}
}
