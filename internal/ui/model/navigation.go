package model

import (
	"context"
	"log/slog"
	"path/filepath"
	"sort"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/crush/internal/ui/sessionnav"
)

// sessionListLoadedMsg carries every session the workspace knows about so
// the UI can derive the session family without touching the database during
// a render. A failed list reports nil, which keeps the previously loaded
// family instead of clearing navigation.
type sessionListLoadedMsg struct {
	sessions []session.Session
}

// loadSessionList reads the workspace's session list off the event loop.
// It runs in parallel with the session load so navigation is ready by the
// time the transcript paints.
func (m *UI) loadSessionList() tea.Cmd {
	return func() tea.Msg {
		sessions, err := m.com.Workspace.ListSessions(context.Background())
		if err != nil {
			slog.Debug("Failed to list sessions for navigation", "error", err)
			return nil
		}
		return sessionListLoadedMsg{sessions: sessions}
	}
}

// applySessionList records the loaded sessions. An empty list leaves the
// family unloaded rather than empty, so a workspace that reports no
// sessions does not wipe a family the UI already knew about.
func (m *UI) applySessionList(sessions []session.Session) {
	m.sessionsLoaded = len(sessions) > 0
	if m.sessionsLoaded {
		m.allSessions = sessions
		m.seedLandingTabs(sessions)
	}
	m.forestCached = false
}

// seedLandingTabs fills an empty landing tab strip with the most recent
// sessions from this working directory. A launch from a different folder
// matches nothing, so it shows no tabs.
func (m *UI) seedLandingTabs(sessions []session.Session) {
	if m.state != uiLanding || len(m.sessionTabs) > 0 || m.com == nil || m.com.Workspace == nil {
		return
	}
	cwd := filepath.Clean(m.com.Workspace.WorkingDir())
	if cwd == "" || cwd == "." {
		return
	}
	matched := make([]session.Session, 0, len(sessions))
	for _, s := range sessions {
		if s.ID == "" || s.ParentSessionID != "" || s.Directory == "" {
			continue
		}
		if filepath.Clean(s.Directory) != cwd {
			continue
		}
		matched = append(matched, s)
	}
	sort.SliceStable(matched, func(i, j int) bool {
		if matched[i].UpdatedAt == matched[j].UpdatedAt {
			return matched[i].CreatedAt > matched[j].CreatedAt
		}
		return matched[i].UpdatedAt > matched[j].UpdatedAt
	})
	for _, s := range matched {
		if len(m.sessionTabs) >= sessionTabsCap {
			break
		}
		m.sessionTabs = append(m.sessionTabs, s.ID)
	}
	if len(m.sessionTabs) > 0 {
		m.activeSessionTab = 0
	}
}

// sessionForest projects the loaded sessions into the session family. The
// zero forest answers every query with a miss, so callers never nil-check.
// The build is cached until the next session list lands: layout and
// rendering ask for the family every frame, and rebuilding it per frame
// would re-sort every session on every tick.
func (m *UI) sessionForest() sessionnav.Forest {
	if !m.sessionsLoaded {
		return sessionnav.Forest{}
	}
	if !m.forestCached {
		m.forestCache = sessionnav.Build(m.allSessions)
		m.forestCached = true
	}
	return m.forestCache
}

// navigateToSession pushes a session onto the navigation stack and loads
// it. Forward history past the current position is dropped, matching how
// a browser truncates redo entries on a new navigation. It reports nil
// without a session or an empty ID, so callers can pass it straight to
// tea.Batch. Navigating to the viewed session is a no-op, so activating
// its tab or picker row cannot duplicate stack entries or reload it.
func (m *UI) navigateToSession(id string) tea.Cmd {
	if id == "" || m.session == nil || id == m.session.ID {
		return nil
	}
	if m.navPos < 0 || m.navPos >= len(m.navStack)-1 {
		m.navStack = append(m.navStack, id)
	} else {
		m.navStack = append(m.navStack[:m.navPos+1], id)
	}
	m.navPos = len(m.navStack) - 1
	return m.loadSession(id)
}

// navigateToParent loads the nearest visible parent session, skipping the
// hidden title sessions a workspace generates. It reports nil at a root,
// so an esc press on a top-level session falls through to its other
// handlers.
func (m *UI) navigateToParent() tea.Cmd {
	if m.session == nil {
		return nil
	}
	parentID, ok := m.sessionForest().Ancestor(m.session.ID)
	if !ok || parentID == "" {
		return nil
	}
	return m.navigateToSession(parentID)
}

// navigateToSibling loads the next (dir > 0) or previous (dir < 0) visible
// child of the current session's parent, wrapping around the ends. It
// reports nil when the session has no siblings, which is every root and
// every only child.
func (m *UI) navigateToSibling(dir int) tea.Cmd {
	if m.session == nil {
		return nil
	}
	sibling, ok := m.sessionForest().SiblingShift(m.session.ID, dir)
	if !ok || sibling == "" {
		return nil
	}
	return m.navigateToSession(sibling)
}

// navBackTarget reports the session a backward step would load without
// changing any state, so input handling can decide before it moves.
func (m *UI) navBackTarget() (string, bool) {
	if m.navPos <= 0 || m.navPos > len(m.navStack)-1 {
		return "", false
	}
	return m.navStack[m.navPos-1], true
}

// navigateBack steps one session back in navigation history. It reports
// nil at the oldest entry.
func (m *UI) navigateBack() tea.Cmd {
	id, ok := m.navBackTarget()
	if !ok {
		return nil
	}
	m.navPos--
	return m.loadSession(id)
}

// navForwardTarget reports the session a forward step would load without
// changing any state.
func (m *UI) navForwardTarget() (string, bool) {
	if m.navPos < 0 || m.navPos >= len(m.navStack)-1 {
		return "", false
	}
	return m.navStack[m.navPos+1], true
}

// navigateForward steps one session forward in navigation history. It
// reports nil at the newest entry.
func (m *UI) navigateForward() tea.Cmd {
	id, ok := m.navForwardTarget()
	if !ok {
		return nil
	}
	m.navPos++
	return m.loadSession(id)
}

// openSubagentPicker opens the subagent family picker over the composer,
// selecting the session being viewed so the list opens where the user is.
// Callers that toggle use [toggleSubagentPicker].
func (m *UI) openSubagentPicker() {
	m.pickerOpen = true
	if m.session != nil {
		m.pickerSelected = m.session.ID
	}
}

// toggleSubagentPicker opens the subagent family picker when it is
// closed and closes it when it is open, so every binding agrees on what
// the key does.
func (m *UI) toggleSubagentPicker() {
	if m.pickerOpen {
		m.closeSubagentPicker()
		return
	}
	m.openSubagentPicker()
}

// closeSubagentPicker closes the subagent family picker.
func (m *UI) closeSubagentPicker() {
	m.pickerOpen = false
}
