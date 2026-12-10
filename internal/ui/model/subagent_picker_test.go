package model

import (
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/require"
)

func TestPickerListsVisibleFamilyWithCurrentMarked(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.pickerShowAll = true
	m.pickerSelected = "a"
	entries := m.pickerEntries()
	require.Len(t, entries, 3)
	require.Equal(t, "p", entries[0].ID)
	require.Equal(t, "a", entries[1].ID)
	require.True(t, entries[1].Current)
	require.Equal(t, "b", entries[2].ID)
	for _, e := range entries {
		require.NotContains(t, e.ID, "title-")
	}
}

func TestPickerActiveFilterKeepsOnlyCurrent(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.pickerShowAll = false
	entries := m.pickerEntries()
	require.Len(t, entries, 1)
	require.True(t, entries[0].Current)
}

func TestPickerEnterNavigatesToSelection(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.pickerShowAll = true
	m.pickerSelected = "b"
	m.focus = uiFocusMain
	m.handleKeyPressMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
	require.False(t, m.pickerOpen)
	require.Equal(t, []string{"a", "b"}, m.navStack)
}

func TestPickerEscCloses(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.focus = uiFocusMain
	m.handleKeyPressMsg(tea.KeyPressMsg{Code: tea.KeyEscape})
	require.False(t, m.pickerOpen)
}

func TestPickerRenderRespectsWidth(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.pickerShowAll = true
	m.pickerSelected = "a"
	out := m.renderSubagentPicker(40)
	for _, line := range strings.Split(out, "\n") {
		require.LessOrEqual(t, ansi.StringWidth(ansi.Strip(line)), 40)
	}
}

func TestPickerMoveSelectionClamps(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	m.pickerOpen = true
	m.pickerShowAll = true
	m.pickerSelected = "p"
	m.movePickerSelection(-1)
	require.Equal(t, "p", m.pickerSelected)
	m.movePickerSelection(1)
	require.Equal(t, "a", m.pickerSelected)
}
