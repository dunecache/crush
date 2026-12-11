package model

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/session"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

// entriesString flattens picker entries for absence assertions.
func entriesString(entries []pickerEntry) string {
	var b strings.Builder
	for _, e := range entries {
		b.WriteString(e.ID)
		b.WriteString(" ")
		b.WriteString(e.Label)
		b.WriteString("\n")
	}
	return b.String()
}

func TestPickerListsVisibleFamilyWithCurrentMarked(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	entries := m.pickerEntries()
	require.Len(t, entries, 3)
	require.Equal(t, "p", entries[0].ID)
	require.False(t, entries[0].Running)
	require.False(t, entries[0].Current)
	require.Equal(t, "a", entries[1].ID)
	require.True(t, entries[1].Current)
	require.Equal(t, "b", entries[2].ID)
	require.NotContains(t, entriesString(entries), "title-p")
}

// By default the picker shows the root, the current session, and any
// running subagents; toggling widens it to the whole family.
func TestPickerFilterShowsRootCurrentAndRunningByDefault(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	visible := m.visiblePickerEntries()
	require.Len(t, visible, 2)
	require.Equal(t, "p", visible[0].ID)
	require.Equal(t, "a", visible[1].ID)

	m.pickerToggleActivity()
	require.True(t, m.pickerShowAll)
	require.Len(t, m.visiblePickerEntries(), 3)
	require.Equal(t, "a", m.pickerSelected)
}

func TestPickerMoveDownWrapsAndUpFromFirstCloses(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.pickerShowAll = true
	m.openSubagentPicker()
	require.Equal(t, "a", m.pickerSelected)

	m.pickerMove(1)
	require.Equal(t, "b", m.pickerSelected)

	m.pickerMove(1)
	require.Equal(t, "p", m.pickerSelected)

	m.pickerMove(-1)
	require.False(t, m.pickerOpen)
}

func TestPickerActivateNavigatesWithoutClosing(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.pickerShowAll = true
	m.openSubagentPicker()
	m.pickerSelected = "b"

	require.NotNil(t, m.pickerActivate())
	require.Equal(t, []string{"a", "b"}, m.navStack)
	require.Equal(t, "b", m.pickerSelected)
	require.True(t, m.pickerOpen)
}

func TestPickerRenderShowsSelectionAndStatusWithinWidth(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.pickerShowAll = true
	m.openSubagentPicker()

	plain := ansi.Strip(m.renderSubagentPicker(80))
	require.Contains(t, plain, "Parent")
	require.Contains(t, plain, "▸")
	require.NotContains(t, plain, "Generate a title")

	narrow := ansi.Strip(m.renderSubagentPicker(40))
	for _, line := range strings.Split(narrow, "\n") {
		require.LessOrEqual(t, ansi.StringWidth(line), 40)
	}
}

func TestPickerEscClosesAndEnterNavigates(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.pickerShowAll = true
	m.openSubagentPicker()

	handled, cmd := m.handlePickerKey(tea.KeyPressMsg{Code: tea.KeyEscape})
	require.True(t, handled)
	require.Nil(t, cmd)
	require.False(t, m.pickerOpen)

	m.openSubagentPicker()
	m.pickerSelected = "b"
	handled, cmd = m.handlePickerKey(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.True(t, handled)
	require.NotNil(t, cmd)
	require.Equal(t, []string{"a", "b"}, m.navStack)
}

func TestPickerEscInDraftDoesNotReturnToParent(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	m.textarea.SetValue("draft")
	cmd := m.runLeaderAction("editor_escape")
	require.Nil(t, cmd)
	require.Equal(t, "a", m.session.ID)
	require.Equal(t, []string{"a"}, m.navStack)
}

func TestPickerInterruptCancelsOnlyTheRunningSelection(t *testing.T) {
	t.Parallel()
	m := newNavTestUI()
	ws := &countingWorkspace{ready: true}
	m.com.Workspace = ws

	// A live dispatch item whose derived child session ID joins the
	// family as a third child of "p".
	m.allSessions = append(m.allSessions, session.Session{
		ID: "m1$$c1", Title: "Live", ParentSessionID: "p", CreatedAt: navBase + 9,
	})
	item := replayDispatchItem(t, m.com.Styles, "m1", "c1", "live", false)
	m.chat.SetMessages(item)

	entries := m.pickerEntries()
	var live pickerEntry
	for _, e := range entries {
		if e.ID == "m1$$c1" {
			live = e
		}
	}
	require.Equal(t, "m1$$c1", live.ID)
	require.True(t, live.Running)

	m.pickerSelected = "m1$$c1"
	require.True(t, m.interruptPickerSelection())
	require.Equal(t, 1, ws.cancelCalls)

	// A finished session has nothing to interrupt.
	m.pickerSelected = "b"
	require.False(t, m.interruptPickerSelection())
	require.Equal(t, 1, ws.cancelCalls)
}
