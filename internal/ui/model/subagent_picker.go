package model

import (
	"strings"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/ui/chat"
	"github.com/charmbracelet/x/ansi"
)

// pickerEntry is one row of the subagent family picker.
type pickerEntry struct {
	// ID is the session ID the row navigates to.
	ID string
	// Label is the dispatch label when the parent transcript knows it,
	// otherwise the session title.
	Label string
	// Title is the session title.
	Title string
	// Status is the human state text, empty when nothing is working.
	Status string
	// Current reports whether this row is the session being viewed.
	Current bool
	// Running reports whether the subagent is still working.
	Running bool
	// Prefix indents the row by its depth in the family tree.
	Prefix string
}

// pickerMaxRows caps the picker height so it never covers the transcript.
const pickerMaxRows = 5

// pickerEntries lists the whole visible session family rooted at the
// current session's root, root first. Hidden title sessions never
// appear. Running state comes from the dispatch items in the current
// transcript, keyed by child session ID, with the busy state as the
// fallback for the session being viewed.
func (m *UI) pickerEntries() []pickerEntry {
	if m.session == nil {
		return nil
	}
	forest := m.sessionForest()
	path := forest.Path(m.session.ID)
	if len(path) == 0 {
		return nil
	}
	rootID := path[0]
	root := forest.ByID[rootID]
	if root == nil || root.Hidden {
		return nil
	}

	runningByID := make(map[string]bool)
	labelByID := make(map[string]string)
	if m.chat != nil {
		for i := range m.chat.Len() {
			item, ok := m.chat.MessageItemAt(i).(*chat.AgentToolMessageItem)
			if !ok {
				continue
			}
			childID, ok := item.ChildSessionID()
			if !ok || childID == "" {
				continue
			}
			if status, ok := item.DispatchStatus(); ok {
				runningByID[childID] = status.Running
				if status.Label != "" {
					labelByID[childID] = status.Label
				}
			}
		}
	}

	ids := append([]string{rootID}, forest.VisibleDescendants(rootID)...)
	entries := make([]pickerEntry, 0, len(ids))
	for _, id := range ids {
		node := forest.ByID[id]
		if node == nil || node.Hidden {
			continue
		}
		title := node.Title
		if title == "" {
			title = id
		}
		label := labelByID[id]
		if label == "" {
			label = title
		}
		current := id == m.session.ID
		running := runningByID[id] || (current && m.isAgentBusy())
		status := ""
		if running {
			status = "Running"
		}
		prefix := ""
		if node.Depth > 0 {
			prefix = strings.Repeat("  ", node.Depth-1) + "└ "
		}
		entries = append(entries, pickerEntry{
			ID: id, Label: label, Title: title, Status: status,
			Current: current, Running: running, Prefix: prefix,
		})
	}
	return entries
}

// visiblePickerEntries applies the active filter: the root, the current
// session, and running subagents by default, or the whole family when
// pickerShowAll widened the list.
func (m *UI) visiblePickerEntries() []pickerEntry {
	entries := m.pickerEntries()
	if m.pickerShowAll || len(entries) == 0 {
		return entries
	}
	out := make([]pickerEntry, 0, len(entries))
	for i, e := range entries {
		if i == 0 || e.Current || e.Running {
			out = append(out, e)
		}
	}
	return out
}

// pickerSelectedIndex finds the selected row, falling back to the
// current session and then the first row.
func (m *UI) pickerSelectedIndex(entries []pickerEntry) int {
	for i, e := range entries {
		if e.ID == m.pickerSelected {
			return i
		}
	}
	for i, e := range entries {
		if e.Current {
			return i
		}
	}
	return 0
}

// pickerWindow returns the visible slice of entries around the
// selection, capped at pickerMaxRows.
func (m *UI) pickerWindow(entries []pickerEntry) []pickerEntry {
	if len(entries) <= pickerMaxRows {
		return entries
	}
	start := m.pickerSelectedIndex(entries) - 2
	if start < 0 {
		start = 0
	}
	if maxStart := len(entries) - pickerMaxRows; start > maxStart {
		start = maxStart
	}
	return entries[start : start+pickerMaxRows]
}

// pickerHeight is the number of layout rows the open picker occupies.
func (m *UI) pickerHeight() int {
	if !m.pickerOpen {
		return 0
	}
	window := m.pickerWindow(m.visiblePickerEntries())
	if len(window) == 0 {
		return 1
	}
	return len(window)
}

// pickerMove moves the selection within the visible entries. Down
// wraps at the end; up from the first row closes the picker, matching
// the composer tab it mirrors.
func (m *UI) pickerMove(dir int) {
	entries := m.visiblePickerEntries()
	if len(entries) == 0 {
		return
	}
	idx := m.pickerSelectedIndex(entries)
	if dir < 0 && idx == 0 {
		m.closeSubagentPicker()
		return
	}
	next := idx + 1
	if dir < 0 {
		next = idx - 1
	}
	next %= len(entries)
	if next < 0 {
		next += len(entries)
	}
	m.pickerSelected = entries[next].ID
}

// pickerToggleActivity flips between active and all subagents, keeping
// the selection on a row that is still visible.
func (m *UI) pickerToggleActivity() {
	m.pickerShowAll = !m.pickerShowAll
	entries := m.visiblePickerEntries()
	if len(entries) == 0 {
		m.pickerSelected = ""
		return
	}
	m.pickerSelected = entries[m.pickerSelectedIndex(entries)].ID
}

// pickerActivate navigates to the selected session. The picker stays
// open over the new session, whose family it then lists; esc closes it.
func (m *UI) pickerActivate() tea.Cmd {
	entries := m.visiblePickerEntries()
	if len(entries) == 0 {
		return nil
	}
	id := entries[m.pickerSelectedIndex(entries)].ID
	m.pickerSelected = id
	return m.navigateToSession(id)
}

// interruptPickerSelection cancels the selected subagent when it is
// running. It reports whether a cancel was issued.
func (m *UI) interruptPickerSelection() bool {
	entries := m.visiblePickerEntries()
	if len(entries) == 0 {
		return false
	}
	entry := entries[m.pickerSelectedIndex(entries)]
	if !entry.Running || entry.ID == "" {
		return false
	}
	if m.com == nil || m.com.Workspace == nil {
		return false
	}
	m.com.Workspace.AgentCancel(entry.ID)
	return true
}

// handlePickerKey consumes picker keys while the picker is open over
// the transcript or an empty composer. Everything else falls through
// to the normal handlers untouched.
func (m *UI) handlePickerKey(msg tea.KeyPressMsg) (bool, tea.Cmd) {
	if !m.pickerOpen || m.state != uiChat || !m.hasSession() {
		return false, nil
	}
	if m.focus == uiFocusEditor && m.textarea.Value() != "" {
		return false, nil
	}
	switch {
	case msg.Code == tea.KeyEscape:
		m.closeSubagentPicker()
		return true, nil
	case msg.Code == tea.KeyEnter:
		return true, m.pickerActivate()
	case msg.Code == tea.KeyDown:
		m.pickerMove(1)
		return true, nil
	case msg.Code == tea.KeyUp:
		m.pickerMove(-1)
		return true, nil
	case msg.Mod&(tea.ModCtrl) != 0 && msg.Code == 'a':
		m.pickerToggleActivity()
		return true, nil
	case msg.Mod&(tea.ModCtrl) != 0 && msg.Code == 'd':
		m.interruptPickerSelection()
		return true, nil
	}
	return false, nil
}

// renderSubagentPicker draws the visible family rows, selected first in
// the user's eye: a marker on the selection, a spinner on running rows,
// and the status word only while the width can carry it.
func (m *UI) renderSubagentPicker(width int) string {
	if !m.pickerOpen || width <= 0 {
		return ""
	}
	t := m.com.Styles
	if t == nil {
		return ""
	}
	entries := m.visiblePickerEntries()
	window := m.pickerWindow(entries)
	if len(window) == 0 {
		return ansi.Truncate(
			t.Resource.RowDescBase.Foreground(t.Resource.DefaultDescFg).Render("No subagents"),
			width, "…")
	}
	selectedID := entries[m.pickerSelectedIndex(entries)].ID

	lines := make([]string, 0, len(window))
	for _, entry := range window {
		marker := "  "
		textStyle := t.Resource.RowDescBase.Foreground(t.Resource.DefaultTitleFg)
		if entry.ID == selectedID {
			marker = "▸ "
			textStyle = t.Tool.AgentName.Bold(true)
		} else if entry.Current {
			textStyle = t.Tool.AgentName
		}

		glyph := t.Resource.OfflineIcon.String()
		if entry.Running {
			glyph = t.Resource.WorkingIcon.Render(subAgentSpinner(m.animClock.frame()))
			if m.reduceMotion || !m.spinnerAllowed(spinnerSubAgents) {
				glyph = t.Resource.WorkingIcon.Render(ensoHalf)
			}
		}

		text := entry.Prefix + entry.Label
		if entry.Title != "" && entry.Title != entry.Label && width >= 80 {
			text += " · " + entry.Title
		}
		line := marker + glyph + " " + textStyle.Render(text)
		if entry.Status != "" && width >= 60 {
			line += " " + t.Resource.RowDescBase.
				Foreground(t.Resource.DefaultDescFg).Render(entry.Status)
		}
		if ansi.StringWidth(line) > width {
			line = ansi.Truncate(line, width, "…")
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, "\n")
}
