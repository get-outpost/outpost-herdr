# Outpost Herdr

A Go daemon that mirrors the coding agents running in
[herdr-core](https://github.com/herdrdev/herdr-core) (`hc`) terminals as Outpost
sessions. It manages local terminals only; each machine runs its own
`outpost-herdr` instance with its own plugin device token. It routes phone
messages and interrupts back to the terminals. It uses the public
[`outpost-go v0.2.0`](https://github.com/get-outpost/outpost-go) SDK, with no
server internal imports and no local module replacements.

The adapter contract is in `outpost-server/okf/architecture/harness-adapters.md`
and `okf/plugins/herdr-adapter.md` (Tasker #148). This repository replaces the
old adapter for legacy `herdr` 0.9.5, which is dropped.

## What it does

- **Transport.** It speaks `hc`'s OpenRPC 1.3.2 JSON-RPC protocol (generation 1)
  through `hc connect` over stdio, or through an explicit Unix socket.
  `events.subscribe` returns an atomic snapshot (`seq`, `terminals[]`), then
  ordered `event` notifications. Remote SSH addresses (`machine/t7`) are
  ignored. Events with a `seq` at or below the snapshot are ignored. A `heartbeat` is expected every
  15 s; 45 s of silence, a broken stream, a notification backlog or a `missed`
  notice resubscribes and emits a fresh authoritative snapshot. `hc` answers no
  other request on a subscribed connection and handles requests on any other
  connection one at a time, so events, terminal lookups and commands each use
  their own connection.
- **Agent filter.** Only live terminals that report OSC 7501 status are agents.
  Plain shells, one-off jobs and exited programs are ignored.
- **Status.** `status.app` maps to a provider (`claude-code` becomes `claude`;
  `pi`, `codex`, `omp`, `opencode`, `antigravity` and unknown apps pass through).
  `status.state` maps `idle`/`done` to `idle`, `working` to `working`, and
  `blocked`/`error` to `blocked`. An unknown state is never turned into `idle`.
- **Lifecycle.** `session.started`, `session.updated` and `session.ended`. A
  daemon restart re-syncs live sessions with `session.updated`, never a second
  `session.started`, and ends sessions that exited while it was down.
- **Delivery adapter (#149).** After a session starts, the daemon publishes
  `session.attached` (once per run). On a clean shutdown it publishes
  `session.detached` for each attached session and leaves the sessions alive.
  `session.ended` is published only when the terminal finishes.
- **Commands.** Only `command.message` and `command.interrupt` whose envelope
  `delivery_device_id` equals this device's ID are executed. The ID comes from
  the SDK's `Me()`. Unstamped and foreign-device commands, `command.approve` and
  encrypted commands are ignored. `command.message` calls `terminal.send`;
  `command.interrupt` calls `terminal.interrupt`. Approvals stay with thin native
  hooks such as `outpost hook`: `hc` reports `status.kind` but has no structured
  approval payload.
- **Conversation content.** `message.created` from native transcripts (below), or
  a status/screen fallback when none can be read.

## Conversation identity and transcripts

`hc` exposes no agent session ID, so the adapter resolves one from each
terminal's `foreground` (pid, argv, cwd):

| Harness | Native ID source | Transcript |
| --- | --- | --- |
| Claude Code (`claude-code`) | `~/.claude/sessions/<foreground.pid>.json` (`sessionId`), then a descendant process of a shell wrapper, then `--resume <uuid>` in `foreground.argv` | `~/.claude/projects/*/<id>.jsonl`, assistant messages only (the hook owns user messages) |
| Pi (`pi`) | The newest OSC 7577 resume record of the terminal in `~/.local/state/herdr-core/<session>/terminals.json` (`resume.words.<pid>.record.argv`, `--session <uuid>`) | `~/.pi/agent/sessions/*/*_<uuid>.jsonl` |
| Everything else | None | None |

A resolved native ID is the Outpost `session_id`, so the adapter and the native
hook publish into one session. A harness that has a resolver but has not found
an ID yet waits out `--session-grace` (default 10 s) before it starts under a
fallback identity.

Without a native ID, the session ID is `hc:<core_id>:<address>`, for example
`hc:2447f682...:t2`. If a native ID appears later, the fallback gets
`session.deleted` (a tombstone) before the native session starts.

**Fallback messages.** When a session has no locally readable transcript, a turn
that completes (`working` to `idle`, or a higher `turn`) or an agent that becomes
`blocked` posts one assistant `message.created`. Its text is the OSC 7501
`status.msg`; if that is empty or unchanged from the last post, it is the tail
of a `terminal.read` screen snapshot. The message ID is stable per session, turn
and kind. Only transitions seen in this run post, so a restart reposts nothing.
Sessions with a local transcript do not use this path.

## Run the daemon

Requires Go 1.27, `hc` 0.1.23 or newer on `PATH` (or `--hc`), an Outpost server,
and a **plugin** device login.

```sh
go build -o /tmp/outpost-herdr ./cmd/outpost-herdr

# Uses the same saved outpost login as the machine's Claude hook.
/tmp/outpost-herdr run --namespace my-machine:default
```

The SDK URL and token resolve independently: nonempty `OUTPOST_URL` and
`OUTPOST_TOKEN` override the corresponding saved login field. The login file is
`$XDG_CONFIG_HOME/outpost/config.json`, falling back to
`~/.config/outpost/config.json`, with JSON keys `url` and `token`. If both values
are supplied through the environment, the login file is not accessed. The daemon
never writes that file or logs the token. Use HTTPS outside localhost.

Recommended deployment: **one plugin device per machine**, shared by the Claude
hook and this daemon through the same login config. Never commit tokens or put
them in service manifests.

By default the daemon runs `hc connect` (with `--session` when set, otherwise the
`HC_SESSION` default). `--socket` connects to an explicit hc Unix socket. SSH
terminals connected to the local core are skipped so each host manages only its
own terminals and transcripts.

Keep `--namespace` stable and unique per machine, hc session and observation
scope. It defaults to `hostname:hc:<session>`. Run **only one daemon per
namespace**. Use a new namespace when changing accounts or relay deployments; a
cursor is meaningful only within its original account log.

| Flag | Default | Behavior |
| --- | --- | --- |
| `--hc` | `hc` | `hc` binary used for `hc connect` |
| `--session` | `$HC_SESSION` | hc session passed to `hc connect` |
| `--socket` | none | Explicit hc Unix socket instead of `hc connect` |
| `--namespace` | `hostname:hc:session` | Fallback identity and durable state scope |
| `--terminal` (`--pane`) | All agents | Observe only this local address (`t7`); use a distinct namespace |
| `--session-grace` | `10s` | Delay unpublished agents without a native ID; `0` disables |
| `--queue-size` | `256` | Maximum queued publications; overflow stops the daemon |
| `--command-max-age` | `2m` | Drop older message/interrupt commands based on envelope `ts` |
| `--flush-timeout` | `5s` | Maximum publication drain on SIGINT/SIGTERM |

Queue size, maximum command age and flush timeout must be positive; grace cannot
be negative. SIGINT/SIGTERM stop observation and command intake, detach delivery,
then drain queued publications under a fresh flush deadline. A deadline or fatal
error is a nonzero exit. A crash cannot detach; the server expires the delivery
attachment after the device has been inactive for 5 minutes.

## Publication and command safety

`Sink.Publish` admits an immutable event to a bounded queue without waiting for
the relay. One worker publishes in order through SDK `PostEvent`, retrying
network/server failures with bounded exponential backoff. HTTP 4xx responses are
logged and dropped, except **401**, which stops the daemon with an authentication
error. Queue overflow and durable-state write failures also stop it. There is no
unbounded memory queue or promise of delivery after a crash.

The command stream starts at `ListSessions().as_of_seq` on the first run, so
historical commands are never executed. The head is persisted before connecting.
Restarts resume from the durable cursor. Initial stream connection failures are
retried with backoff; established-stream reconnect and deduplication come from
the SDK. HTTP 401/403 on stream handshakes are terminal.

Only event-frame sequences advance the durable cursor. `ready.head_seq` and ack
sequences do not. Commands for another or no delivery device, unsupported,
encrypted, non-local-session and over-age commands are ignored. Ignored commands
still advance the cursor, so they are never replayed.

**Command delivery is at-most-once across daemon restarts, not exactly-once.**
The cursor is durably saved **before** a command is handed to the adapter. A crash
between those steps can lose that command, but will not replay a potentially
already executed prompt or interrupt. There are no automatic command retries.

Before each command the adapter re-reads the terminal (`terminal.get`) and checks
that it still carries the same session. `terminal.send` waits for unsent local
drafts. A transport error during a command is fatal and is not retried.

**Messages to a blocked agent are held.** `terminal.send` refuses a `blocked`
terminal before it types anything, so the daemon keeps the message in memory and
delivers it after the decision, in order with later messages for that session.
It is dropped when it is older than `--command-max-age`, when a later interrupt
arrives, or on a clean shutdown.

**Interrupts are checked.** `terminal.interrupt` sends `Esc` to status-reporting
agents and reports the effect. If the agent still works after 3 s, `Esc` is sent
once more, because with vim keys the first one only leaves insert mode. Any other
stop key is never repeated.

A message or interrupt that did not take effect is logged and published as
`notification.created {title, message, command_id}`, so the user sees it in the
session. A held message is dropped without a notice if its session ends or the
daemon crashes.

## Durable lifecycle recovery

State lives at `$XDG_STATE_HOME/outpost-herdr/<sha256(namespace)>.json`, falling
back to `~/.local/state/outpost-herdr/`. The private directory is mode `0700`,
files `0600`. Atomic replacement stores the cursor, published-live session IDs
and per-session transcript checkpoints together. Corrupt state is fatal, not
silently reset to zero. State contains IDs/cursors, offsets, file fingerprints
and deduplication hashes in plaintext, but no token, message text or native path.

Starts and updates accepted by the server add a live ID; accepted ends and
tombstones remove it. After the first authoritative snapshot on startup,
previously live IDs absent from it receive `session.ended`. Live agents are
re-synced with `session.updated {status,title,cwd}`; an unknown status is omitted
rather than fabricated. Those sessions then attach again.

A session disappears from the snapshot when its terminal finishes or is removed,
and receives `session.ended`.

## Native conversation content

`run` observes native transcripts independently of the hc watcher and emits
`message.created {role,text,message_id}`. Only user turns and final assistant
text are relayed. Thinking, system entries, tool calls/results, and assistant
tool-call preambles are excluded.

| Provider | Native source and supported text |
| --- | --- |
| `pi` | The `~/.pi/agent/sessions/*/*_<uuid>.jsonl` file named by its OSC 7577 resume record; native message envelopes |
| `omp` | Native message envelopes when a transcript path is declared; `hc` does not resolve OMP paths yet |
| `claude` | Exact session ID under `~/.claude/projects/*/<id>.jsonl`; assistant text only |
| `codex` | The parser exists, but `hc` does not resolve Codex session IDs yet, so Codex terminals use the status/screen fallback. Matching rollout under `$CODEX_HOME/sessions` or `~/.codex/sessions`; canonical `response_item` user messages and explicitly final assistant messages |
| Others | No native parser; admitted daemon messages can use the fallback below |

Codex assistant records require `phase: "final_answer"` or `channel: "final"`.
Mirrored `event_msg` / `input_item` records, streaming deltas and unmarked legacy
assistant records are deliberately not relayed: importing both representations
would duplicate turns or expose unfinished commentary. Ambiguous or unsafe
session discovery is treated as unavailable, not guessed from cwd or newest file.

First sight backfills the last **20 eligible conversational messages** in order,
then tails new complete lines. Every message is at most **32 KiB of UTF-8**,
including a visible truncation marker. A partial final line waits for its
newline. Replacement, truncation, rotation and rewritten prefixes trigger safe
re-scanning with persisted seen IDs, including IDs skipped by initial backfill.
Raw JSONL records above 16 MiB are drained/skipped rather than allocated without
bound. No real transcript content is committed in the parser fixtures.

`message_id` hashes the session plus native entry ID, or uses a deterministic
offset/content hash when no native ID exists; it never reveals a native path.
Checkpoints share the atomic namespace state file. A clean shutdown performs a
final tail scan before draining the relay queue, so clean restarts do not repost
the backfill or old messages.

Checkpoint advancement follows **queue admission**, not the server's HTTP ack.
The queue is not a durable outbox: a crash can lose admitted messages or leave a
small admission/checkpoint replay window. Stable IDs allow downstream dedupe;
HTTP retry ambiguity is not an exactly-once guarantee. Large first-run backfills
may require increasing `--queue-size` for many simultaneous sessions.

### Claude ownership and no-transcript fallback

For **Claude, the daemon publishes assistant messages only**, including when no
transcript can be found: there is no user fallback. Claude Code's
`UserPromptSubmit` hook publishes user text even when the prompt was injected
through `terminal.send`. Publishing it here too would duplicate that turn. If the
hook is absent, the app's optimistic Sent bubble still covers phone-sent text;
terminal user turns are not supplied by this daemon for Claude.

For other providers, an admitted `command.message` produces a user
`message.created` with a stable command-based ID only when the agent declares
**no supported native transcript source**. A Pi path reference or a Codex
session ID reserves native ownership even before its file exists or the tailer
attaches. A temporarily missing/unreadable file must not trigger a fallback that
duplicates the later native turn. Rejected prompts produce no fallback; there is
no synthetic assistant reply. If a previously unsupported source becomes
readable later, an echo is suppressed only with positive entry / command
identity; matching text alone never discards a real repeated turn.

## JSON-lines dry run

```sh
# Read-only typed agent snapshot, then exit.
/tmp/outpost-herdr dry-run --snapshot

# Read-only Outpost event JSON lines; no server, credentials or state file.
/tmp/outpost-herdr dry-run --namespace my-machine:preview
```

Bare invocations without a subcommand retain this dry-run behavior. This mode is
metadata/status-only: it does not attach, open native transcripts or persist
offsets. Stdin is ignored unless `--commands` is passed. With that opt-in, stdin
command JSON lines can intentionally control a locally mapped session:

```json
{"id":"local-1","type":"command.message","session_id":"<actual-session-id>","payload":{"text":"Please run the tests"}}
{"id":"local-2","type":"command.interrupt","session_id":"<actual-session-id>","payload":{}}
```

Use IDs emitted by the current adapter. Bad command JSON, invalid actionable
commands, execution and output failures stop it. `run` ignores stdin and
consumes the authenticated SDK stream instead.

## Service examples

Use an external supervised daemon per hc session.

- [launchd LaunchAgent](docs/services/org.get-outpost.herdr.plist): edit the
  absolute executable/log paths and unique namespace. launchd has a minimal
  `PATH`, so add `--hc /absolute/path/to/hc`. Create a user-writable log
  directory first. The example allows ten seconds for the default five-second
  flush and throttles failure restarts.
- [systemd user unit](docs/services/outpost-herdr.service): expects the binary in
  `~/.local/bin`, uses `%H:default` as namespace, and sends logs to the journal.

Both examples read the shared login file; neither embeds credentials. **No
service is installed by this repository or by running the daemon.** If increasing
`--flush-timeout`, also increase the service manager's stop timeout.

## Packages and verification

| Package | Responsibility |
| --- | --- |
| `internal/hc` | `hc` JSON-RPC client, subscription recovery, OSC 7501 filtering and mapping, native ID and transcript resolution |
| `internal/herdr` | Domain model (`Agent`, `Snapshot`) and the `Source` interface |
| `internal/adapter` | Identity, grace/promotion, lifecycle, attach/detach, fallback messages, command execution |
| `internal/relay` | SDK publication queue, command stream, device-ID filtering, durable dispatch safety, shutdown |
| `internal/state` | Atomic namespace cursor, live sessions and transcript checkpoints |
| `internal/config` | Environment-first shared login loading |
| `internal/transcript` | Native text parsing, bounded asynchronous tailing, backfill and admitted-message fallback |
| `cmd/outpost-herdr` | Daemon, scoped observation and JSON-lines dry run |

```sh
go vet ./...
go test -race ./...
go build ./cmd/outpost-herdr
```

Tests use an in-memory fake `hc` JSON-RPC core (hello, `events.subscribe`,
`terminal.*`), in-memory agent sources and HTTP/WebSocket relay
servers; they never touch a real core. Timer tests use `testing/synctest`.
`dry-run --snapshot` and `dry-run` only read from a live core. Live E2E must use
its **own scratch terminal/agent** and an isolated namespace/state directory;
never send test input to existing terminals. Credentials and personal paths must
stay outside Git.
