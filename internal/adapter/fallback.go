package adapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/get-outpost/outpost-go"
	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

const (
	maxFallbackBytes = 6000
	maxFallbackLines = 40
)

// hasTranscript reports whether the transcript manager can tail this agent's
// conversation from a local file, so that screen fallbacks would duplicate it.
func hasTranscript(agent herdr.Agent) bool {
	return !agent.Remote && agent.AgentSession != nil && strings.TrimSpace(agent.AgentSession.Value) != ""
}

// fallbackMessage surfaces OSC 7501 status.msg, or else a terminal.read
// snapshot, when a turn completes or the agent blocks and no transcript can be
// read. It only fires on transitions observed in this run, so a restart never
// reposts, and its message ID is stable per session and turn.
func (r *runner) fallbackMessage(ctx context.Context, id string, previous session, current *session) error {
	if len(previous.agents) == 0 || len(current.agents) == 0 {
		return nil
	}
	agent, before := current.agents[0], previous.agents[0]
	if hasTranscript(agent) {
		return nil
	}
	completed := current.status == outpost.StatusIdle &&
		(previous.status == outpost.StatusWorking || agent.Turn > before.Turn)
	blocked := current.status == outpost.StatusBlocked && previous.status != outpost.StatusBlocked
	if !completed && !blocked {
		return nil
	}
	text := strings.TrimSpace(agent.StatusMsg)
	if text == "" || text == previous.lastText {
		// The message is absent or left over from an earlier turn.
		screen, err := r.adapter.source.Read(ctx, agent.PaneID)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			r.adapter.Logger.Debug("terminal read for fallback message failed", "terminal", agent.PaneID, "error", err)
			screen = ""
		}
		text = screenTail(screen)
	}
	if text == "" || text == previous.lastText {
		return nil
	}
	kind := "turn"
	if blocked {
		kind = "blocked"
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s:%d:%s", len(id), id, agent.Turn, kind)))
	messageID := "hc-turn:" + hex.EncodeToString(sum[:16])
	if err := r.publish(ctx, outpost.MessageCreated, id, map[string]any{
		"role": "assistant", "text": text, "message_id": messageID,
	}); err != nil {
		return err
	}
	current.lastText = text
	return nil
}

// screenTail keeps the last non-blank lines of a terminal screen.
func screenTail(screen string) string {
	lines := strings.Split(strings.ReplaceAll(screen, "\r\n", "\n"), "\n")
	for i := range lines {
		lines[i] = strings.TrimRight(lines[i], " \t")
	}
	for len(lines) > 0 && lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	for len(lines) > 0 && lines[0] == "" {
		lines = lines[1:]
	}
	if len(lines) > maxFallbackLines {
		lines = lines[len(lines)-maxFallbackLines:]
	}
	text := strings.Join(lines, "\n")
	if len(text) > maxFallbackBytes {
		text = text[len(text)-maxFallbackBytes:]
		for !utf8.ValidString(text) && len(text) > 0 {
			text = text[1:]
		}
	}
	return strings.TrimSpace(text)
}
