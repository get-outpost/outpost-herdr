package adapter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/get-outpost/outpost-go"
	"github.com/get-outpost/outpost-herdr/internal/herdr"
)

const (
	// heldRetryInterval bounds how late a held message is retried or expired
	// when no snapshot reports the change.
	heldRetryInterval = 2 * time.Second
	// defaultHold limits messages whose sink sets no expiry.
	defaultHold = 2 * time.Minute
)

type targetChangedError struct{ pane, session string }

func (e targetChangedError) Error() string {
	return fmt.Sprintf("pane %q no longer identifies session %q", e.pane, e.session)
}

// accept runs one command from the sink. A message to an agent that waits for a
// decision is held until the agent accepts it or it expires. Later messages for
// that session queue behind it. An interrupt cancels them: they were sent
// before the user asked the agent to stop.
func (r *runner) accept(ctx context.Context, command Command) error {
	if command.Enc == "" {
		switch command.Type {
		case outpost.CommandMessage:
			if r.holds(command.SessionID) {
				r.hold(command)
				return nil
			}
		case outpost.CommandInterrupt:
			if err := r.cancelHeld(ctx, command.SessionID); err != nil {
				return err
			}
		}
	}
	err := r.execute(ctx, command)
	if command.Type == outpost.CommandMessage && errors.Is(err, herdr.ErrBlocked) {
		r.adapter.Logger.Info("holding an Outpost message until the agent is unblocked", "command", command.ID)
		r.hold(command)
		return nil
	}
	return r.settle(ctx, command, err)
}

// settle turns a rejected command into a log line and a notice for the user.
// Any other error is fatal.
func (r *runner) settle(ctx context.Context, command Command, err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, herdr.ErrRejected) || ctx.Err() != nil {
		return fmt.Errorf("command %q (%s): %w", command.ID, command.Type, err)
	}
	r.adapter.Logger.Warn("herdr-core rejected an Outpost command", "command", command.ID, "type", command.Type, "error", err)
	if command.Type == outpost.CommandInterrupt {
		return r.notice(ctx, command, "Stop not confirmed", "The agent may still be working after your stop request. Try again or check its terminal.")
	}
	return r.undelivered(ctx, command, "the agent's terminal did not accept it")
}

func (r *runner) holds(session string) bool {
	return slices.ContainsFunc(r.held, func(command Command) bool { return command.SessionID == session })
}

func (r *runner) hold(command Command) {
	if command.Expires.IsZero() {
		command.Expires = time.Now().Add(defaultHold)
	}
	r.held = append(r.held, command)
}

// flushHeld retries held messages in order. A message that is still refused
// keeps the later ones for its session waiting.
func (r *runner) flushHeld(ctx context.Context) error {
	pending := r.held
	r.held = nil
	for _, command := range pending {
		if current, exists := r.sessions[command.SessionID]; !exists || !current.started {
			r.adapter.Logger.Warn("dropping a held Outpost message: its session is gone", "command", command.ID)
			continue
		}
		if !time.Now().Before(command.Expires) {
			if err := r.undelivered(ctx, command, "the agent was waiting for a decision for too long"); err != nil {
				return err
			}
			continue
		}
		if r.holds(command.SessionID) {
			r.hold(command)
			continue
		}
		err := r.execute(ctx, command)
		var changed targetChangedError
		switch {
		case errors.Is(err, herdr.ErrBlocked):
			r.hold(command)
		case errors.As(err, &changed):
			if err := r.undelivered(ctx, command, "the agent's terminal now runs another session"); err != nil {
				return err
			}
		default:
			if err := r.settle(ctx, command, err); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *runner) cancelHeld(ctx context.Context, session string) error {
	pending := r.held
	r.held = nil
	for _, command := range pending {
		if command.SessionID != session {
			r.hold(command)
			continue
		}
		if err := r.undelivered(ctx, command, "you stopped the agent first"); err != nil {
			return err
		}
	}
	return nil
}

// abandonHeld reports held messages on a clean shutdown. The command cursor has
// already moved past them, so a restarted daemon cannot deliver them.
func (r *runner) abandonHeld(ctx context.Context) {
	for _, command := range r.held {
		_ = r.undelivered(ctx, command, "Outpost stopped on this machine before the agent was ready")
	}
	r.held = nil
}

func (r *runner) undelivered(ctx context.Context, command Command, reason string) error {
	r.adapter.Logger.Warn("Outpost message not delivered", "command", command.ID, "reason", reason)
	return r.notice(ctx, command, "Message not delivered", "Your message was not delivered: "+reason+".")
}

// notice tells the user about a command that the server accepted but the agent
// did not get. The app's timeline shows only the message, so it must stand alone.
func (r *runner) notice(ctx context.Context, command Command, title, message string) error {
	return r.publish(ctx, outpost.NotificationCreated, command.SessionID, map[string]any{
		"title": title, "message": message, "command_id": command.ID,
	})
}
