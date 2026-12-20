package hc

import (
	"strings"

	"github.com/get-outpost/outpost-go"
)

// Status is one OSC 7501 record. The words are the program's own.
type Status struct {
	App   string  `json:"app"`
	State string  `json:"state"`
	Msg   string  `json:"msg"`
	Title string  `json:"title"`
	Kind  *string `json:"kind"`
}

type Foreground struct {
	PID  int      `json:"pid"`
	Name string   `json:"name"`
	Argv []string `json:"argv"`
	Cwd  string   `json:"cwd"`
}

// Terminal holds the fields of hc's Terminal that the adapter uses.
type Terminal struct {
	Address    string            `json:"address"`
	Name       *string           `json:"name"`
	Labels     map[string]string `json:"labels"`
	Argv       []string          `json:"argv"`
	Cwd        string            `json:"cwd"`
	State      string            `json:"state"`
	Reported   bool              `json:"reported"`
	Status     *Status           `json:"status"`
	Title      string            `json:"title"`
	Turn       uint64            `json:"turn"`
	Foreground *Foreground       `json:"foreground"`
}

// machineOf returns the SSH-connected machine name of an address such as
// "macbook-air/t2"; local addresses have none.
// outpost-herdr ignores remote addresses: each machine runs its own daemon.
func machineOf(address string) string {
	if i := strings.LastIndex(address, "/"); i > 0 {
		return address[:i]
	}
	return ""
}

// ReportsStatus reports whether the terminal is a live OSC 7501 agent right now
// (reported, with a current status record). Plain shells and one-off jobs never
// report; a program that exited has no status any more.
func (t Terminal) ReportsStatus() bool {
	return t.State == "live" && t.Status != nil && strings.TrimSpace(t.Status.App) != ""
}

// Provider maps status.app to an Outpost provider identifier. Unknown apps
// pass through unchanged (lowercased), matching the provider vocabulary.
func Provider(app string) string {
	app = strings.ToLower(strings.TrimSpace(app))
	switch app {
	case "claude-code", "claude_code", "claudecode", "claude":
		return outpost.ProviderClaude
	}
	return app
}

// NormalizeState maps status.state to an Outpost status. Unknown states return
// "" so the adapter never fabricates idle.
func NormalizeState(state string) string {
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "idle", "done":
		return outpost.StatusIdle
	case "working":
		return outpost.StatusWorking
	case "blocked", "error":
		return outpost.StatusBlocked
	}
	return ""
}
