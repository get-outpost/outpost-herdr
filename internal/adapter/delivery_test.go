package adapter

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/get-outpost/outpost-go"
	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

func hcAgent(address, state string) herdr.Agent {
	return herdr.Agent{
		PaneID: address, TerminalID: address, CoreID: "core-1", Agent: "codex", AgentStatus: state,
		Cwd: "/work", Title: "Task",
	}
}

func deliveryAdapter(source *fakeSource, sink Sink) *Adapter {
	a := New(source, sink, "test-installation")
	a.DeliveryAdapter = true
	a.SessionGracePeriod = 0
	return a
}

func types(events []Event) []string {
	out := make([]string, len(events))
	for i, event := range events {
		out[i] = event.Type + ":" + event.SessionID
	}
	return out
}

func TestSessionIDPrefersNativeThenNamespacedHCFallback(t *testing.T) {
	agent := hcAgent("box/t2", "idle")
	if id, _ := SessionID("ns", agent); id != "hc:core-1:box/t2" {
		t.Fatalf("fallback ID = %q", id)
	}
	agent.NativeID = "01a28efe-1af2"
	agent.AgentSession = &herdr.SessionRef{Kind: "path", Value: "/sessions/x.jsonl"}
	if id, _ := SessionID("ns", agent); id != "01a28efe-1af2" {
		t.Fatalf("native ID = %q", id)
	}
	other := hcAgent("t2", "idle")
	other.CoreID = "core-2"
	a, _ := SessionID("ns", hcAgent("t2", "idle"))
	b, _ := SessionID("ns", other)
	if a == b {
		t.Fatal("two cores must not share a fallback ID")
	}
}

func TestAttachesOnceAfterStartAndDetachesOnCleanShutdown(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(1)
	bridge := deliveryAdapter(source, sink)
	done, cancel := runConfiguredAdapter(t, bridge, source)
	first, second := hcAgent("t1", "working"), hcAgent("t2", "idle")
	first.NativeID = "native-1"
	source.apply(t, first, second)
	source.apply(t, first, second) // a refresh must not attach again
	want := []string{
		"session.started:hc:core-1:t2", "session.updated:hc:core-1:t2", "session.attached:hc:core-1:t2",
		"session.started:native-1", "session.updated:native-1", "session.attached:native-1",
	}
	if got := types(sink.Events()); !reflect.DeepEqual(got, want) {
		t.Fatalf("events = %v\nwant %v", got, want)
	}
	cancel()
	if err := receiveError(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v", err)
	}
	got := types(sink.Events())
	tail := got[len(want):]
	if !reflect.DeepEqual(tail, []string{"session.detached:hc:core-1:t2", "session.detached:native-1"}) &&
		!reflect.DeepEqual(tail, []string{"session.detached:native-1", "session.detached:hc:core-1:t2"}) {
		t.Fatalf("shutdown events = %v", tail)
	}
	for _, event := range got {
		if strings.HasPrefix(event, "session.ended") {
			t.Fatalf("a clean release must leave sessions alive: %v", got)
		}
	}
}

func TestEndedSessionIsNotDetached(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(1)
	done, cancel := runConfiguredAdapter(t, deliveryAdapter(source, sink), source)
	source.apply(t, hcAgent("t1", "idle"))
	source.apply(t)
	cancel()
	receiveError(t, done)
	got := types(sink.Events())
	if last := got[len(got)-1]; last != "session.ended:hc:core-1:t1" {
		t.Fatalf("events = %v", got)
	}
}

func TestRestartReconcilesWithoutDuplicateStartAndReattaches(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(1)
	bridge := deliveryAdapter(source, sink)
	bridge.PreviouslyLive = []string{"native-1", "gone"}
	runConfiguredAdapter(t, bridge, source)
	agent := hcAgent("t1", "idle")
	agent.NativeID = "native-1"
	source.apply(t, agent)
	want := []string{"session.ended:gone", "session.updated:native-1", "session.attached:native-1"}
	if got := types(sink.Events()); !reflect.DeepEqual(got, want) {
		t.Fatalf("restart events = %v, want %v", got, want)
	}
}

func TestNativePendingAgentWaitsForGraceThenPromotesWithTombstone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		source, sink := newFakeSource(), NewMemorySink(1)
		bridge := deliveryAdapter(source, sink)
		bridge.SessionGracePeriod = 10 * time.Second
		runConfiguredAdapter(t, bridge, source)
		agent := hcAgent("t1", "working")
		agent.Agent, agent.NativePending = "claude", true
		source.apply(t, agent)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		if events := sink.Events(); len(events) != 0 {
			t.Fatalf("pending native ID did not wait: %v", types(events))
		}
		agent.NativeID, agent.NativePending = "native-1", false
		source.apply(t, agent)
		want := []string{"session.started:native-1", "session.updated:native-1", "session.attached:native-1"}
		if got := types(sink.Events()); !reflect.DeepEqual(got, want) {
			t.Fatalf("late native ID inside grace = %v", got)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		source, sink := newFakeSource(), NewMemorySink(1)
		bridge := deliveryAdapter(source, sink)
		bridge.SessionGracePeriod = 10 * time.Second
		runConfiguredAdapter(t, bridge, source)
		agent := hcAgent("t1", "working")
		agent.Agent, agent.NativePending = "claude", true
		source.apply(t, agent)
		time.Sleep(11 * time.Second)
		synctest.Wait()
		fallback := "hc:core-1:t1"
		agent.NativeID, agent.NativePending = "native-1", false
		source.apply(t, agent)
		got := types(sink.Events())
		want := []string{
			"session.started:" + fallback, "session.updated:" + fallback, "session.attached:" + fallback,
			"session.deleted:" + fallback, "session.started:native-1", "session.updated:native-1", "session.attached:native-1",
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("fallback promotion = %v\nwant %v", got, want)
		}
	})
}

func messages(events []Event) []Event {
	var out []Event
	for _, event := range events {
		if event.Type == outpost.MessageCreated {
			out = append(out, event)
		}
	}
	return out
}

func TestFallbackMessagesOnTurnCompletionAndBlocked(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(1)
	runConfiguredAdapter(t, deliveryAdapter(source, sink), source)
	agent := hcAgent("t1", "idle")
	source.apply(t, agent)
	if len(messages(sink.Events())) != 0 {
		t.Fatal("the first observation must not post a message")
	}
	agent.AgentStatus, agent.Turn = "working", 1
	source.apply(t, agent)
	agent.AgentStatus, agent.StatusMsg = "idle", "Pushed to origin/main."
	source.apply(t, agent)
	got := messages(sink.Events())
	if len(got) != 1 || got[0].Payload["role"] != "assistant" || got[0].Payload["text"] != "Pushed to origin/main." {
		t.Fatalf("completion message = %#v", got)
	}
	id, _ := got[0].Payload["message_id"].(string)
	if !strings.HasPrefix(id, "hc-turn:") {
		t.Fatalf("message id = %q", id)
	}
	// Same turn, same text: nothing more.
	source.apply(t, agent)
	if len(messages(sink.Events())) != 1 {
		t.Fatal("duplicate fallback message")
	}
	// Blocked without status.msg falls back to the screen.
	source.mu.Lock()
	source.screen = "Do you want to proceed?\n  1. Yes\n  2. No\n\n"
	source.mu.Unlock()
	agent.AgentStatus, agent.StatusMsg, agent.Turn = "working", "", 2
	source.apply(t, agent)
	agent.AgentStatus = "blocked"
	source.apply(t, agent)
	got = messages(sink.Events())
	if len(got) != 2 || got[1].Payload["text"] != "Do you want to proceed?\n  1. Yes\n  2. No" {
		t.Fatalf("blocked message = %#v", got)
	}
}

func TestFallbackMessagesSkipAgentsWithTranscripts(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(1)
	runConfiguredAdapter(t, deliveryAdapter(source, sink), source)
	withTranscript := hcAgent("t1", "working")
	withTranscript.AgentSession = &herdr.SessionRef{Kind: "id", Value: "native-local", Agent: "codex"}
	withoutTranscript := hcAgent("t2", "working")
	withoutTranscript.NativeID = "native-fallback"
	withoutTranscript.AgentSession = nil
	source.apply(t, withTranscript, withoutTranscript)
	withTranscript.AgentStatus, withoutTranscript.AgentStatus, withoutTranscript.StatusMsg = "idle", "idle", "done via status"
	withTranscript.StatusMsg = "must not appear"
	source.apply(t, withTranscript, withoutTranscript)
	got := messages(sink.Events())
	if len(got) != 1 || got[0].SessionID != "native-fallback" || got[0].Payload["text"] != "done via status" {
		t.Fatalf("messages = %#v", got)
	}
}

func TestRejectedCommandIsLoggedNotFatalAndLaterCommandsRun(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(4)
	source.promptErr = fmt.Errorf("%w: blocked", herdr.ErrRejected)
	done, cancel := runConfiguredAdapter(t, deliveryAdapter(source, sink), source)
	agent := hcAgent("t1", "idle")
	agent.NativeID = "native-1"
	source.apply(t, agent)
	ctx := context.Background()
	if err := sink.Send(ctx, Command{ID: "c1", Type: outpost.CommandMessage, SessionID: "native-1", Payload: map[string]any{"text": "hi"}}); err != nil {
		t.Fatal(err)
	}
	if got := receiveAction(t, source); got.text != "hi" {
		t.Fatalf("message action = %#v", got)
	}
	if err := sink.Send(ctx, Command{ID: "c2", Type: outpost.CommandInterrupt, SessionID: "native-1"}); err != nil {
		t.Fatal(err)
	}
	if got := receiveAction(t, source); !reflect.DeepEqual(got.keys, []string{"interrupt"}) {
		t.Fatalf("interrupt action = %#v", got)
	}
	select {
	case err := <-done:
		t.Fatalf("a rejected command stopped the adapter: %v", err)
	default:
	}
	cancel()
}

func TestApproveAndUnknownCommandsNeverReachTheTerminal(t *testing.T) {
	source, sink := newFakeSource(), NewMemorySink(4)
	runConfiguredAdapter(t, deliveryAdapter(source, sink), source)
	agent := hcAgent("t1", "idle")
	agent.NativeID = "native-1"
	source.apply(t, agent)
	ctx := context.Background()
	for _, kind := range []string{outpost.CommandApprove, "command.future"} {
		_ = sink.Send(ctx, Command{ID: kind, Type: kind, SessionID: "native-1", Payload: map[string]any{"approval_id": "a", "decision": "allow"}})
	}
	_ = sink.Send(ctx, Command{ID: "m", Type: outpost.CommandMessage, SessionID: "native-1", Payload: map[string]any{"text": "after"}})
	if got := receiveAction(t, source); got.text != "after" {
		t.Fatalf("approve/unknown leaked into the terminal: %#v", got)
	}
}
