// Package herdr defines the adapter's terminal-agent domain model. The hc
// package translates herdr-core terminals into these types; nothing here knows
// about the wire protocol.
package herdr

import (
	"context"
	"errors"
)

// ErrRejected marks a control request that herdr-core refused or could not
// apply (unknown terminal, blocked terminal, unreachable machine). It is a
// per-command failure, not evidence that the transport is broken.
var ErrRejected = errors.New("herdr-core rejected the request")

// ErrBlocked marks a prompt that herdr-core refused, without typing anything,
// because the agent is waiting for a decision. Every ErrBlocked is also an
// ErrRejected, but the same prompt can succeed once the decision is made.
var ErrBlocked = errors.New("agent is waiting for a decision")

// SessionRef is the transcript source of an agent. Kind "id" names a native
// conversation ID (Claude, Codex); kind "path" names a transcript file (Pi).
type SessionRef struct {
	Source string `json:"source"`
	Agent  string `json:"agent"`
	Kind   string `json:"kind"`
	Value  string `json:"value"`
}

// Agent is one live, local status-reporting terminal (OSC 7501). PaneID and
// TerminalID both carry the hc address, such as "t7".
type Agent struct {
	PaneID      string `json:"pane_id"`
	TerminalID  string `json:"terminal_id"`
	CoreID      string `json:"core_id,omitempty"`
	Agent       string `json:"agent"`
	AgentStatus string `json:"agent_status"`
	StatusMsg   string `json:"status_msg,omitempty"`
	StatusKind  string `json:"status_kind,omitempty"`
	Turn        uint64 `json:"turn,omitempty"`

	Cwd                   string `json:"cwd"`
	ForegroundCwd         string `json:"foreground_cwd"`
	Name                  string `json:"name"`
	DisplayAgent          string `json:"display_agent"`
	Title                 string `json:"title"`
	TerminalTitle         string `json:"terminal_title"`
	TerminalTitleStripped string `json:"terminal_title_stripped"`

	// NativeID is the harness's own conversation ID when it was resolved. It
	// wins over every fallback identity. AgentSession is the transcript source.
	NativeID     string      `json:"native_id,omitempty"`
	AgentSession *SessionRef `json:"agent_session"`
	// NativePending reports that the harness has a resolver but it has not
	// found an ID yet, so a fallback identity should wait out the grace period.
	NativePending bool `json:"native_pending,omitempty"`
}

// Snapshot is the authoritative current set of agents.
type Snapshot struct {
	Agents []Agent `json:"agents"`
}

// Source separates the adapter from transport and permits fake-backed tests.
type Source interface {
	Watch(context.Context, func(Snapshot) error) error
	GetAgent(context.Context, string) (Agent, error)
	Prompt(context.Context, string, string) error
	Interrupt(context.Context, string) error
	// Read returns the terminal's current screen text.
	Read(context.Context, string) (string, error)
}
