package hc

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// FileReader reads a text file on the core's own machine (machine "") or on an
// SSH-connected machine, relative paths starting at that machine's home.
type FileReader interface {
	ReadFile(ctx context.Context, machine, path string) ([]byte, error)
}

// Resolution is what the adapter learns about a terminal's native conversation.
type Resolution struct {
	NativeID string
	// Path is a local transcript file (Pi); empty when none is readable here.
	Path string
	// Pending reports that this provider has a resolver that found nothing yet.
	Pending bool
}

type resolver struct {
	home       string
	stateRoots func() []string // herdr-core state directories holding terminals.json
	remote     FileReader
	processes  func() map[int]int // pid -> ppid; nil disables descendant lookup

	mu         sync.Mutex
	psAt       time.Time
	psTable    map[int]int
	termFile   string
	termStamp  string
	termParsed map[string]coreTerminal
}

func newResolver(remote FileReader) *resolver {
	home, _ := os.UserHomeDir()
	return &resolver{
		home: home, remote: remote, processes: processTable,
		stateRoots: defaultStateRoots,
	}
}

func defaultStateRoots() []string {
	root := os.Getenv("XDG_STATE_HOME")
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return nil
		}
		root = filepath.Join(home, ".local", "state")
	}
	base := filepath.Join(root, "herdr-core")
	if session := os.Getenv("HC_SESSION"); session != "" && !strings.ContainsAny(session, `/\`) {
		return []string{filepath.Join(base, session)}
	}
	entries, err := os.ReadDir(base)
	if err != nil {
		return nil
	}
	var roots []string
	for _, entry := range entries {
		if entry.IsDir() {
			roots = append(roots, filepath.Join(base, entry.Name()))
		}
	}
	return roots
}

// Resolve finds the native conversation for a status-reporting terminal.
// Claude (pid file, then --resume) and Pi (OSC 7577 resume records) have
// resolvers; every other provider returns the zero Resolution and keeps a
// namespaced fallback identity.
func (r *resolver) Resolve(ctx context.Context, t Terminal, provider string) Resolution {
	switch provider {
	case "claude":
		id := r.claudeID(ctx, t)
		return Resolution{NativeID: id, Pending: id == ""}
	case "pi":
		if machineOf(t.Address) != "" {
			// Resume records live in the remote core's state directory.
			return Resolution{}
		}
		id := r.piID(t)
		if id == "" {
			return Resolution{Pending: true}
		}
		return Resolution{NativeID: id, Path: r.piPath(id)}
	}
	return Resolution{}
}

func (r *resolver) claudeID(ctx context.Context, t Terminal) string {
	machine := machineOf(t.Address)
	fg := t.Foreground
	if fg == nil {
		return ""
	}
	if fg.PID > 0 {
		if id := r.claudePIDFile(ctx, machine, fg.PID); id != "" {
			return id
		}
		if machine == "" {
			if id := r.claudeDescendant(ctx, fg); id != "" {
				return id
			}
		}
	}
	return resumeArgument(fg.Argv)
}

func (r *resolver) claudePIDFile(ctx context.Context, machine string, pid int) string {
	name := strconv.Itoa(pid) + ".json"
	var data []byte
	var err error
	if machine == "" {
		if r.home == "" {
			return ""
		}
		data, err = os.ReadFile(filepath.Join(r.home, ".claude", "sessions", name))
	} else if r.remote != nil {
		data, err = r.remote.ReadFile(ctx, machine, path.Join(".claude", "sessions", name))
	} else {
		return ""
	}
	if err != nil {
		return ""
	}
	var record struct {
		PID       int    `json:"pid"`
		SessionID string `json:"sessionId"`
	}
	if json.Unmarshal(data, &record) != nil || record.PID != pid || !safeID(record.SessionID) {
		return ""
	}
	return record.SessionID
}

// claudeDescendant handles `fish -lic 'command claude'` wrappers: the terminal's
// foreground leader is a shell, and Claude is its child with its own pid file.
func (r *resolver) claudeDescendant(ctx context.Context, fg *Foreground) string {
	if r.processes == nil || r.home == "" {
		return ""
	}
	table := r.processTable()
	var found []string
	for pid := range table {
		if pid == fg.PID || !descends(table, pid, fg.PID) {
			continue
		}
		if id := r.claudePIDFile(ctx, "", pid); id != "" {
			found = append(found, id)
		}
	}
	sort.Strings(found)
	if len(found) == 1 {
		return found[0]
	}
	return ""
}

func descends(table map[int]int, pid, ancestor int) bool {
	for range 64 {
		parent, ok := table[pid]
		if !ok || parent <= 1 {
			return false
		}
		if parent == ancestor {
			return true
		}
		pid = parent
	}
	return false
}

func (r *resolver) processTable() map[int]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.psTable == nil || time.Since(r.psAt) > 2*time.Second {
		r.psTable, r.psAt = r.processes(), time.Now()
	}
	return r.psTable
}

func processTable() map[int]int {
	out, err := exec.Command("ps", "-Ao", "pid=,ppid=").Output()
	if err != nil {
		return nil
	}
	table := make(map[int]int)
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			continue
		}
		pid, err1 := strconv.Atoi(fields[0])
		ppid, err2 := strconv.Atoi(fields[1])
		if err1 == nil && err2 == nil {
			table[pid] = ppid
		}
	}
	return table
}

// resumeArgument returns the UUID after --resume/-r/--session-id in argv.
func resumeArgument(argv []string) string {
	for i := 0; i < len(argv)-1; i++ {
		switch argv[i] {
		case "--resume", "-r", "--session-id":
			if safeID(argv[i+1]) && strings.Count(argv[i+1], "-") == 4 {
				return argv[i+1]
			}
		}
	}
	return ""
}

func safeID(id string) bool {
	if id == "" || len(id) > 200 {
		return false
	}
	for _, char := range id {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') ||
			(char >= '0' && char <= '9') || char == '-' || char == '_' {
			continue
		}
		return false
	}
	return true
}

// coreTerminal is the part of herdr-core's persisted terminal record that holds
// OSC 7577 resume records.
type coreTerminal struct {
	Address string `json:"address"`
	Resume  struct {
		Words map[string]struct {
			Time   int64 `json:"time"`
			Record *struct {
				Argv []string `json:"argv"`
			} `json:"record"`
		} `json:"words"`
	} `json:"resume"`
}

// piID reads the newest resume record of this terminal that carries
// `--session <uuid>`, from herdr-core's persisted terminals.json.
func (r *resolver) piID(t Terminal) string {
	for _, root := range r.stateRoots() {
		terminals := r.persistedTerminals(filepath.Join(root, "terminals.json"))
		for _, record := range terminals {
			if record.Address != t.Address {
				continue
			}
			var best int64 = -1
			id := ""
			for _, word := range record.Resume.Words {
				if word.Record == nil {
					continue
				}
				if value := sessionArgument(word.Record.Argv); value != "" && word.Time > best {
					best, id = word.Time, value
				}
			}
			if id != "" {
				return id
			}
		}
	}
	if t.Foreground != nil {
		return sessionArgument(t.Foreground.Argv)
	}
	return ""
}

func sessionArgument(argv []string) string {
	for i := 0; i < len(argv)-1; i++ {
		if argv[i] == "--session" && safeID(argv[i+1]) {
			return argv[i+1]
		}
	}
	return ""
}

func (r *resolver) persistedTerminals(file string) map[string]coreTerminal {
	info, err := os.Stat(file)
	if err != nil || !info.Mode().IsRegular() {
		return nil
	}
	stamp := info.ModTime().String() + "/" + strconv.FormatInt(info.Size(), 10)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.termFile == file && r.termStamp == stamp {
		return r.termParsed
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil
	}
	var disk struct {
		Terminals map[string]coreTerminal `json:"terminals"`
	}
	if json.Unmarshal(data, &disk) != nil {
		return nil
	}
	r.termFile, r.termStamp, r.termParsed = file, stamp, disk.Terminals
	return disk.Terminals
}

// piPath finds ~/.pi/agent/sessions/<project>/<time>_<uuid>.jsonl. An absent or
// ambiguous match yields no transcript instead of a guess.
func (r *resolver) piPath(id string) string {
	if r.home == "" {
		return ""
	}
	root := filepath.Join(r.home, ".pi", "agent", "sessions")
	matches, err := filepath.Glob(filepath.Join(root, "*", "*_"+id+".jsonl"))
	if err != nil || len(matches) != 1 {
		return ""
	}
	info, err := os.Lstat(matches[0])
	if err != nil || !info.Mode().IsRegular() {
		return ""
	}
	return matches[0]
}

// rpcFileReader reads remote files with hc's file.read RPC.
type rpcFileReader struct{ client *Client }

func (f rpcFileReader) ReadFile(ctx context.Context, machine, file string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	params := map[string]any{"path": file}
	if machine != "" {
		params["on"] = machine
	}
	var result struct {
		Text string `json:"text"`
	}
	if err := f.client.Call(ctx, "file.read", params, &result, true); err != nil {
		return nil, err
	}
	return []byte(result.Text), nil
}
