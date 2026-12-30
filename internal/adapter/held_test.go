package adapter

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/get-outpost/outpost-go"
	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

type heldFixture struct {
	source *fakeSource
	sink   *MemorySink
	cancel context.CancelFunc
}

// blockedFixture runs an adapter with one agent that refuses prompts because it
// waits for a decision.
func blockedFixture(t *testing.T) *heldFixture {
	t.Helper()
	f := &heldFixture{source: newFakeSource(), sink: NewMemorySink(8)}
	f.promptErr(fmt.Errorf("%w: %w", herdr.ErrRejected, herdr.ErrBlocked))
	_, f.cancel = runConfiguredAdapter(t, deliveryAdapter(f.source, f.sink), f.source)
	f.source.apply(t, nativeAgent("t1", "native", "blocked"))
	return f
}

func (f *heldFixture) promptErr(err error) {
	f.source.mu.Lock()
	f.source.promptErr = err
	f.source.mu.Unlock()
}

func (f *heldFixture) message(t *testing.T, id string) {
	t.Helper()
	send(t, f.sink, Command{ID: id, Type: outpost.CommandMessage, SessionID: "native",
		Payload: map[string]any{"text": id}, Expires: time.Now().Add(20 * time.Second)})
	synctest.Wait()
}

// attempts drains what reached the terminal: message text, or the stop key.
func (f *heldFixture) attempts() []string {
	var out []string
	for {
		select {
		case action := <-f.source.actions:
			out = append(out, action.text+strings.Join(action.keys, ""))
		default:
			return out
		}
	}
}

func (f *heldFixture) notices() []string {
	var out []string
	for _, event := range f.sink.Events() {
		if event.Type == outpost.NotificationCreated {
			out = append(out, fmt.Sprintf("%v: %v", event.Payload["command_id"], event.Payload["message"]))
		}
	}
	return out
}

func TestBlockedMessagesAreDeliveredOnceInOrderAfterTheDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.message(t, "two")
		if got := f.attempts(); !reflect.DeepEqual(got, []string{"one"}) {
			t.Fatalf("attempts while blocked = %v", got)
		}
		f.promptErr(nil)
		f.source.apply(t, nativeAgent("t1", "native", "working"))
		synctest.Wait()
		if got := f.attempts(); !reflect.DeepEqual(got, []string{"one", "two"}) {
			t.Fatalf("delivered = %v", got)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := f.attempts(); got != nil {
			t.Fatalf("delivered again: %v", got)
		}
		if got := f.notices(); got != nil {
			t.Fatalf("notices for delivered messages: %v", got)
		}
	})
}

func TestBlockedMessageIsRetriedWithoutASnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.attempts()
		f.promptErr(nil)
		time.Sleep(heldRetryInterval)
		synctest.Wait()
		if got := f.attempts(); !reflect.DeepEqual(got, []string{"one"}) {
			t.Fatalf("delivered = %v", got)
		}
	})
}

func TestBlockedMessageExpiresWithANotice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		time.Sleep(21 * time.Second)
		synctest.Wait()
		f.attempts()
		f.promptErr(nil)
		f.source.apply(t, nativeAgent("t1", "native", "working"))
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := f.attempts(); got != nil {
			t.Fatalf("expired message was delivered: %v", got)
		}
		want := []string{"one: Your message was not delivered: the agent was waiting for a decision for too long."}
		if got := f.notices(); !reflect.DeepEqual(got, want) {
			t.Fatalf("notices = %v", got)
		}
	})
}

func TestInterruptCancelsHeldMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.promptErr(nil)
		send(t, f.sink, Command{ID: "stop", Type: outpost.CommandInterrupt, SessionID: "native"})
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := f.attempts(); !reflect.DeepEqual(got, []string{"one", "interrupt"}) {
			t.Fatalf("attempts = %v", got)
		}
		if got := f.notices(); !reflect.DeepEqual(got, []string{"one: Your message was not delivered: you stopped the agent first."}) {
			t.Fatalf("notices = %v", got)
		}
	})
}

func TestShutdownAndSessionEndDoNotLeaveHeldMessages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.cancel()
		synctest.Wait()
		if got := f.notices(); len(got) != 1 || !strings.Contains(got[0], "Outpost stopped") {
			t.Fatalf("shutdown notices = %v", got)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.attempts()
		f.source.apply(t)
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := f.attempts(); got != nil {
			t.Fatalf("message outlived its session: %v", got)
		}
	})
}

func TestHeldMessageNeverReachesAnotherSessionInTheTerminal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.message(t, "one")
		f.attempts()
		f.promptErr(nil)
		f.source.setAgents(nativeAgent("t1", "replacement", "idle"))
		time.Sleep(heldRetryInterval)
		synctest.Wait()
		if got := f.attempts(); got != nil {
			t.Fatalf("message reached the replacement session: %v", got)
		}
		if got := f.notices(); len(got) != 1 || !strings.Contains(got[0], "another session") {
			t.Fatalf("notices = %v", got)
		}
	})
}

func TestOtherRejectionsNotifyWithoutRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := blockedFixture(t)
		f.promptErr(herdr.ErrRejected)
		f.source.mu.Lock()
		f.source.keysErr = herdr.ErrRejected
		f.source.mu.Unlock()
		f.message(t, "one")
		send(t, f.sink, Command{ID: "stop", Type: outpost.CommandInterrupt, SessionID: "native"})
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := f.attempts(); !reflect.DeepEqual(got, []string{"one", "interrupt"}) {
			t.Fatalf("attempts = %v", got)
		}
		want := []string{
			"one: Your message was not delivered: the agent's terminal did not accept it.",
			"stop: The agent may still be working after your stop request. Try again or check its terminal.",
		}
		if got := f.notices(); !reflect.DeepEqual(got, want) {
			t.Fatalf("notices = %v", got)
		}
	})
}
