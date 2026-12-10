package agent

import (
	"context"
	"errors"
	"testing"
	"time"

	"charm.land/fantasy"
	"github.com/charmbracelet/crush/internal/message"

	"github.com/stretchr/testify/require"
)

func newBusyTestCoordinator(main SessionAgent) *coordinator {
	return &coordinator{
		mainAgent:     main,
		mainAgentName: "coder",
		agents:        map[string]SessionAgent{"coder": main},
	}
}

// A prompt is accepted before its run registers as active. Anything asking
// whether a session may be modified must be told it is busy in that window,
// or it acts on a session that is about to run.
func TestHasPendingWork_CoversAcceptedButNotYetActiveRuns(t *testing.T) {
	t.Parallel()
	sa, _ := newCancelTestAgent(t)

	require.False(t, sa.HasPendingWork("sid"), "an untouched session is idle")

	accept := sa.BeginAccepted("sid")
	require.True(t, sa.HasPendingWork("sid"),
		"a session with an accepted run is busy before the run starts")

	accept.Close()
	require.False(t, sa.HasPendingWork("sid"), "closing the last accept frees it")
}

// Sibling accepts must not free the session until the last one closes.
func TestHasPendingWork_StaysBusyWhileAnyAcceptRemains(t *testing.T) {
	t.Parallel()
	sa, _ := newCancelTestAgent(t)

	first := sa.BeginAccepted("sid")
	second := sa.BeginAccepted("sid")

	first.Close()
	require.True(t, sa.HasPendingWork("sid"), "one accept still outstanding")

	second.Close()
	require.False(t, sa.HasPendingWork("sid"))
}

// Run holds its own accept while asking whether to queue, so HasActiveTurn
// must not count accepts or a run would queue behind itself.
func TestHasActiveTurn_IgnoresTheCallersOwnAccept(t *testing.T) {
	t.Parallel()
	sa, _ := newCancelTestAgent(t)

	accept := sa.BeginAccepted("sid")
	t.Cleanup(accept.Close)

	require.False(t, sa.HasActiveTurn("sid"),
		"an accept alone is not an active turn")
	require.True(t, sa.HasPendingWork("sid"),
		"but observers must still see work in flight")
}

// Summarize rewrites the transcript, so an accepted run about to start
// must block it just like an active one.
func TestSummarize_RefusesWhileARunIsAccepted(t *testing.T) {
	t.Parallel()
	sa, _ := newCancelTestAgent(t)

	accept := sa.BeginAccepted("sid")
	t.Cleanup(accept.Close)

	err := sa.Summarize(t.Context(), "sid", sa.Model(), nil, nil)
	require.ErrorIs(t, err, ErrSessionBusy)
}

// Shutdown and agent switching key off IsBusy, so an accepted run counts.
func TestIsBusy_CoversAcceptedRuns(t *testing.T) {
	t.Parallel()
	sa, _ := newCancelTestAgent(t)

	require.False(t, sa.IsBusy())
	accept := sa.BeginAccepted("sid")
	require.True(t, sa.IsBusy())
	accept.Close()
	require.False(t, sa.IsBusy())
}

// A sub-agent runs on its own agent instance, so the main agent knows
// nothing of its session. trackSubSession registers it as live.
func TestCoordinatorIsSessionBusy_LiveSubSession(t *testing.T) {
	t.Parallel()
	main, _ := newCancelTestAgent(t)
	coord := newBusyTestCoordinator(main)

	require.False(t, coord.IsSessionBusy("child"))

	forget := coord.trackSubSession("child")
	require.True(t, coord.IsSessionBusy("child"),
		"a live sub-session is busy even when no parent run is registered")
	require.False(t, coord.IsSessionBusy("other"))

	forget()
	require.False(t, coord.IsSessionBusy("child"))
}

// Top-level sessions fall through to the agent, accepts included.
func TestCoordinatorIsSessionBusy_TopLevelSession(t *testing.T) {
	t.Parallel()
	main, _ := newCancelTestAgent(t)
	coord := newBusyTestCoordinator(main)

	require.False(t, coord.IsSessionBusy("solo"))
	accept := main.BeginAccepted("solo")
	t.Cleanup(accept.Close)
	require.True(t, coord.IsSessionBusy("solo"))
}

// Resolving a session must never read the database: it runs per session
// in list endpoints and on keystrokes.
func TestCoordinatorIsSessionBusy_NeedsNoSessionService(t *testing.T) {
	t.Parallel()
	main, _ := newCancelTestAgent(t)
	coord := newBusyTestCoordinator(main)
	require.Nil(t, coord.sessions, "no session service wired")

	forget := coord.trackSubSession("child")
	defer forget()
	require.True(t, coord.IsSessionBusy("child"))
	require.False(t, coord.IsSessionBusy("unrelated"))
}

// blockingStreamModel blocks in Stream until released, so a summarize
// that has claimed the session stays observably in-flight.
type blockingStreamModel struct{ release chan struct{} }

func (m *blockingStreamModel) Provider() string { return "fake" }
func (m *blockingStreamModel) Model() string    { return "fake-model" }
func (m *blockingStreamModel) Generate(context.Context, fantasy.Call) (*fantasy.Response, error) {
	return &fantasy.Response{Content: fantasy.ResponseContent{fantasy.TextContent{Text: "x"}}, FinishReason: fantasy.FinishReasonStop}, nil
}
func (m *blockingStreamModel) Stream(ctx context.Context, _ fantasy.Call) (fantasy.StreamResponse, error) {
	return func(yield func(fantasy.StreamPart) bool) {
		select {
		case <-m.release:
		case <-ctx.Done():
			return
		}
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeTextDelta, ID: "1", Delta: "summary"})
		yield(fantasy.StreamPart{Type: fantasy.StreamPartTypeFinish, FinishReason: fantasy.FinishReasonStop})
	}, nil
}
func (m *blockingStreamModel) GenerateObject(context.Context, fantasy.ObjectCall) (*fantasy.ObjectResponse, error) {
	return nil, errors.New("not implemented")
}
func (m *blockingStreamModel) StreamObject(context.Context, fantasy.ObjectCall) (fantasy.ObjectStreamResponse, error) {
	return nil, errors.New("not implemented")
}

// Two concurrent manual Summarize calls must claim the session atomically:
// exactly one proceeds into the model stream, the other gets
// ErrSessionBusy (#18).
func TestSummarize_ConcurrentManualCallsClaimAtomically(t *testing.T) {
	t.Parallel()
	sa, env := newCancelTestAgent(t)

	sess, err := env.sessions.Create(t.Context(), "summarize race")
	require.NoError(t, err)
	_, err = env.messages.Create(t.Context(), sess.ID, message.CreateMessageParams{
		Role:  message.User,
		Parts: []message.ContentPart{message.TextContent{Text: "hello"}},
	})
	require.NoError(t, err)

	release := make(chan struct{})
	blocking := &blockingStreamModel{release: release}
	// Build the agent with the blocking model so CatwalkCfg is populated
	// (sa.Model() on a noModels agent is the zero Model).
	sa = testSessionAgent(env, blocking, blocking, "system").(*sessionAgent)
	model := sa.Model()
	model.Model = blocking

	errs := make(chan error, 2)
	for range 2 {
		go func() {
			errs <- sa.Summarize(t.Context(), sess.ID, model, nil, nil)
		}()
	}

	// One call must report busy while the winner is blocked in Stream.
	var busySeen bool
	timeout := time.After(10 * time.Second)
	for !busySeen {
		select {
		case err := <-errs:
			busySeen = errors.Is(err, ErrSessionBusy)
			if !busySeen {
				t.Fatalf("loser returned non-busy error %v (both may have entered)", err)
			}
		case <-timeout:
			t.Fatal("second Summarize did not return ErrSessionBusy while first was in flight; both entered")
		}
	}

	close(release)
	require.NoError(t, <-errs)
}
