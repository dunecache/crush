package model

import (
	"strings"
	"testing"
	"time"

	"charm.land/bubbles/v2/textarea"
	"charm.land/catwalk/v3/pkg/catwalk"
	"github.com/charmbracelet/crush/internal/config"
	"github.com/charmbracelet/crush/internal/permission"
	"github.com/charmbracelet/crush/internal/version"
	"github.com/charmbracelet/crush/internal/workspace"
	uv "github.com/charmbracelet/ultraviolet"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func newHomeEditorUI() *UI {
	ui := newPrismTestUI()
	ui.state = uiOnboarding
	ui.focus = uiFocusEditor
	ui.homePrompt = true
	ui.textarea = textarea.New()
	ui.textarea.SetWidth(firstScreenInputWidth(80))
	ui.textarea.SetPromptFunc(firstScreenAxisIndent, ui.homePromptFunc)
	ui.askExample = "fix broken tests"
	ui.textarea.Placeholder = ui.composerPlaceholder()
	return ui
}

func TestHomePromptHasNoChevronOrGutter(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	view := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, view, homeBar)
	require.NotContains(t, view, ":::")
	require.Contains(t, view, homePlaceholder)
}

func TestHomeContextElidesFromTheLeft(t *testing.T) {
	t.Parallel()

	parent, leaf := firstScreenPathParts("/opt/very/deep/nested/project/scripts/tui-capture")
	require.Equal(t, "…/scripts/", parent)
	require.Equal(t, "tui-capture", leaf)
}

func TestHomeFooterShowsOnlyVersionFlushRight(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.com.Workspace = &testWorkspace{cfg: &config.Config{Options: &config.Options{}}}

	for _, width := range []int{40, 120} {
		footer := ansi.Strip(ui.homeFooter(width))
		require.NotContains(t, footer, "/tmp/crush-test", "the working directory moved off the footer")
		require.NotContains(t, footer, "commands")
		require.NotContains(t, footer, "quit")
		require.Contains(t, footer, version.Version)
		require.True(t, strings.HasSuffix(footer, version.Version+"  "), "version is flush right at width %d", width)
	}
}

func TestHomeNarrowLayoutDropsPadding(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	wide := strings.Count(ansi.Strip(ui.firstScreenEditorView(80)), "\n")
	narrow := strings.Count(ansi.Strip(ui.firstScreenEditorView(48)), "\n")
	require.Less(t, narrow, wide)
}

func TestHomeHasNoResumeLine(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	for _, w := range []int{48, 80, 140} {
		view := ansi.Strip(ui.firstScreenView(w, 19))
		require.NotContains(t, view, "resume")
		require.NotContains(t, view, "ctrl+s")
	}
}

func TestHomeWordmarkIsBlockFontAndCentered(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	view := ansi.Strip(ui.firstScreenView(80, 19))
	require.Contains(t, view, "█", "the wordmark uses block letterforms")
	require.Contains(t, view, "crush "+version.Version, "the dim line under the wordmark names the version")
	require.NotContains(t, view, "c r u s h", "the spaced wordmark is gone")

	leading := -1
	content := 0
	for _, l := range strings.Split(view, "\n") {
		if !strings.Contains(l, "█") {
			continue
		}
		lead := len(l) - len(strings.TrimLeft(l, " "))
		if leading == -1 {
			leading = lead
		}
		require.Equal(t, leading, lead, "all wordmark rows share a left edge")
		content = max(content, ansi.StringWidth(strings.TrimSpace(l)))
	}
	require.GreaterOrEqual(t, leading, 0)
	require.LessOrEqual(t, leading+content, 80, "the wordmark fits the terminal")
	require.InDelta(t, float64(leading), float64(80-content)/2, 1, "the wordmark is centred")
}

func TestHomeRiskMarker(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	require.NotContains(t, ansi.Strip(ui.firstScreenEditorView(80)), "!")
	ui.permModeCache.set(permission.PermissionModeYolo)
	require.Contains(t, ansi.Strip(ui.firstScreenEditorView(80)), "!")
}

// homeReadyModel returns a UI on the home screen with a connected model.
func homeReadyModel() *UI {
	ui := newHomeEditorUI()
	ui.agentReady = true
	ui.agentModel = workspace.AgentModel{
		Agent:      config.AgentCoder,
		CatwalkCfg: catwalk.Model{Name: "Claude Sonnet"},
		ModelCfg:   config.SelectedModel{Provider: "anthropic", Model: "claude-sonnet-4-5"},
	}
	return ui
}

// containsEnsoArc reports whether the view shows a working glyph.
func containsEnsoArc(view string) bool {
	for _, glyph := range ensoArc {
		if strings.Contains(view, glyph) {
			return true
		}
	}
	return false
}

func TestHomeChipShowsConnectingArc(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.homeConnecting = true
	view := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, view, "connecting")
	require.NotContains(t, view, "no model yet")
	require.NotContains(t, view, "help")
	require.NotContains(t, view, "commands")
	require.NotContains(t, view, "set up")
	require.True(t, containsEnsoArc(view), "the turning arc is one of the four ensō quadrant glyphs")
}

func TestHomeChipConnectFillRendersHalfRing(t *testing.T) {
	t.Parallel()

	ui := homeReadyModel()
	ui.homeConnectFrames = 3
	view := ansi.Strip(ui.firstScreenEditorView(80))
	// While the fill plays the ring is half drawn, not yet filled.
	require.Contains(t, view, ensoHalf)
	require.NotContains(t, view, ensoFull)

	ui.homeConnectFrames = 0
	view = ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, view, "Build · Claude Sonnet")
	require.Contains(t, view, "commands")
}

func TestHomeBusyLineShowsArcAndElapsed(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	// The busy line only appears while the agent works.
	require.Empty(t, ui.firstScreenBusy())

	ui.agentBusyCache.set(true)
	ui.homeBusySince = time.Now().Add(-65 * time.Second)
	view := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, view, "working")
	require.Contains(t, view, "1m 05s")
	require.True(t, containsEnsoArc(view), "the busy line draws the ensō arc")
	require.Contains(t, view, homeBar, "the prompt keeps its bar while busy")
}

func TestHomeDockStepsThePromptDown(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.updateLayoutAndSize()
	// Loading a saved session only changes state; it must not arm the dock,
	// or an idle (frozen) clock would leave the prompt stuck mid-screen.
	ui.setState(uiChat, uiFocusEditor)
	require.Nil(t, ui.homeDock, "a bare state change must not arm the dock")

	// The first send captures the home prompt before leaving the screen.
	ui.setState(uiLanding, uiFocusEditor)
	ui.updateLayoutAndSize()
	ui.startHomeDock()
	ui.setState(uiChat, uiFocusEditor)
	require.NotNil(t, ui.homeDock, "the first send must arm the dock")

	// The dock starts at the home prompt position, one frame before it
	// moves, and ends where the chat editor rests.
	docked := ui.generateLayout(ui.width, ui.height)
	require.Equal(t, ui.homeDock.editor.Min.Y, docked.editor.Min.Y, "the dock starts where the prompt lives")

	ui.homeDock.frame = 1
	mid := ui.generateLayout(ui.width, ui.height)
	require.Greater(t, mid.editor.Min.Y, ui.homeDock.editor.Min.Y)
	require.Less(t, mid.editor.Min.Y, mid.editor.Max.Y-1)

	// At the last frame the editor has arrived: the layout equals the
	// one the chat computes with no dock in flight.
	ui.homeDock.frame = homeDockFrames
	arrived := ui.generateLayout(ui.width, ui.height)
	ui.homeDock = nil
	rest := ui.generateLayout(ui.width, ui.height)
	require.Equal(t, rest.editor, arrived.editor)
	require.Equal(t, rest.main, arrived.main)
}

func TestReduceMotionFreezesClockAndDock(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.reduceMotion = true
	ui.animClock.reduceMotion = true
	ui.updateLayoutAndSize()

	require.Nil(t, ui.animClock.ensure(func() bool { return true }))
	require.False(t, ui.animClock.running)

	ui.startHomeDock()
	require.Nil(t, ui.homeDock, "reduced motion cuts instead of stepping")
	ui.setState(uiChat, uiFocusEditor)
	require.Nil(t, ui.homeDock)
}

func TestReduceMotionUsesStaticArcGlyph(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.reduceMotion = true

	ui.homeConnecting = true
	connecting := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, connecting, ensoHalf)
	require.False(t, containsEnsoArc(connecting), "the connecting chip holds a still half ring")

	ui.homeConnecting = false
	ui.agentBusyCache.set(true)
	ui.homeBusySince = time.Now().Add(-5 * time.Second)
	busy := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, busy, "working")
	require.Contains(t, busy, ensoHalf)
	require.False(t, containsEnsoArc(busy), "the busy line holds a still half ring")
}

func TestHomeCursorUsesTheCenteredColumn(t *testing.T) {
	t.Parallel()

	for _, state := range []uiState{uiOnboarding, uiLanding} {
		ui := newHomeEditorUI()
		ui.state = state
		ui.width, ui.height = 80, 24
		ui.textarea.Focus()
		ui.textarea.SetVirtualCursor(false)
		ui.textarea.SetValue("abcdef")
		ui.textarea.CursorEnd()
		ui.layout = ui.generateLayout(80, 24)

		scr := uv.NewScreenBuffer(80, 24)
		cur := ui.Draw(scr, scr.Bounds())
		require.NotNil(t, cur)

		offset, _ := firstScreenMetrics(ui.layout.editor.Dx())
		want := ui.layout.editor.Min.X + offset + ui.textarea.Cursor().X
		require.Equal(t, want, cur.X, "cursor must follow the centered prompt column in %v", state)
	}
}

func TestConnectingClearsWhenTheAgentReportsReady(t *testing.T) {
	t.Parallel()

	ui := homeReadyModel()
	// The agent has been picked but has not reported ready yet.
	ui.agentReady = false
	ui.homeConnecting = true
	ui.applyBusyState(busyStateMsg{gen: ui.busyFetchGen, ready: true, model: ui.agentModel})
	require.False(t, ui.homeConnecting)
	require.Equal(t, 3, ui.homeConnectFrames, "the ring closes over three frames")
}

func TestHomeStatusLineIsSingleRowWhileWorking(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.agentBusyCache.set(true)
	ui.homeBusySince = time.Now().Add(-12 * time.Second)
	view := ansi.Strip(ui.firstScreenEditorView(80))
	require.Contains(t, view, "working")
	require.Contains(t, view, "12s")
	require.NotContains(t, view, "no model yet", "the chip is replaced by the busy line while working")
	require.NotContains(t, view, "commands")
}

func TestHomeHintsFollowStateTable(t *testing.T) {
	t.Parallel()

	noModel := ansi.Strip(newHomeEditorUI().firstScreenEditorView(80))
	require.Contains(t, noModel, ensoOpen+"  no model yet")
	require.Contains(t, noModel, "ctrl+l")
	require.Contains(t, noModel, "set up")
	// The key is shown once, next to its object, not in the footer.
	require.NotContains(t, noModel, "begin")

	ready := ansi.Strip(homeReadyModel().firstScreenEditorView(80))
	require.Contains(t, ready, "shift+tab")
	require.Contains(t, ready, "mode")
	require.Contains(t, ready, "ctrl+p")
	require.Contains(t, ready, "commands")

	working := newHomeEditorUI()
	working.agentBusyCache.set(true)
	workingView := ansi.Strip(working.firstScreenEditorView(80))
	require.Contains(t, workingView, "esc")
	require.Contains(t, workingView, "interrupt")

	narrow := ansi.Strip(newHomeEditorUI().firstScreenEditorView(50))
	require.Contains(t, narrow, "?")
	require.Contains(t, narrow, "help")
	require.NotContains(t, narrow, "commands")
}

func TestHomeReadyStatusNamesModeAndModel(t *testing.T) {
	t.Parallel()

	ready := ansi.Strip(homeReadyModel().firstScreenEditorView(80))
	require.Contains(t, ready, "Build · Claude Sonnet")

	narrow := ansi.Strip(homeReadyModel().firstScreenEditorView(50))
	require.Contains(t, narrow, "Claude Sonnet")
	require.NotContains(t, narrow, "Build ·")

	planned := homeReadyModel()
	planned.mode = uiInputModePlan
	require.Contains(t, ansi.Strip(planned.firstScreenEditorView(80)), "Plan · Claude Sonnet")
}

func TestHomeDropsContextLineBelow44Columns(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.com.Workspace = &testWorkspace{cfg: &config.Config{Options: &config.Options{}}}

	ui.width = 44
	require.Contains(t, ansi.Strip(ui.firstScreenView(40, 19)), "crush-test", "terminal width 44 keeps the context line")

	ui.width = 43
	require.NotContains(t, ansi.Strip(ui.firstScreenView(39, 19)), "crush-test", "terminal width 43 drops it")
}

func TestHomeNarrowBoundaryAt59And60(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.width = 64
	ui.com.Workspace = &testWorkspace{cfg: &config.Config{Options: &config.Options{}}}

	narrowFooter := ansi.Strip(ui.homeFooter(59))
	require.NotContains(t, narrowFooter, "/tmp/crush-test")
	require.Contains(t, narrowFooter, version.Version)

	wideFooter := ansi.Strip(ui.homeFooter(60))
	require.NotContains(t, wideFooter, "/tmp/crush-test")
	require.Contains(t, wideFooter, version.Version)

	narrowEditor := strings.Count(ansi.Strip(ui.firstScreenEditorView(59)), "\n")
	wideEditor := strings.Count(ansi.Strip(ui.firstScreenEditorView(60)), "\n")
	require.Equal(t, wideEditor-2, narrowEditor, "the surface padding rows drop below 60")

	ui.firstScreenProbe.GitStatus = "2 modified"
	require.Contains(t, ansi.Strip(ui.firstScreenView(60, 19)), "review diff")
	require.NotContains(t, ansi.Strip(ui.firstScreenView(59, 19)), "review diff", "quick starts are gated at 60")
}

func TestHomeBusyHintWinsAtNarrowWidth(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	ui.agentBusyCache.set(true)
	ui.homeBusySince = time.Now()
	view := ansi.Strip(ui.firstScreenEditorView(50))
	require.Contains(t, view, "esc")
	require.Contains(t, view, "interrupt")
	require.Contains(t, view, "working")
	require.NotContains(t, view, "? help", "busy precedence beats the narrow hint")
}

func TestHomeFooterFitsVersionAtEveryWidth(t *testing.T) {
	t.Parallel()

	ui := newHomeEditorUI()
	for _, width := range []int{20, 40, 60, 120} {
		footer := ansi.Strip(ui.homeFooter(width))
		require.LessOrEqual(t, ansi.StringWidth(footer), width)
		require.Contains(t, footer, version.Version)
		require.True(t, strings.HasSuffix(footer, version.Version+"  "), "the version is flush right at width %d", width)
	}
}
