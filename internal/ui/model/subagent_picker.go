package model

import (
	"fmt"
	"strings"

	"github.com/charmbracelet/crush/internal/ui/chat"
	"github.com/charmbracelet/x/ansi"
)

// pickerWindowSize is the most entry rows the subagent picker shows at
// once. Rows outside the window collapse into "more" hint lines.
const pickerWindowSize = 5

// pickerSuffixMinWidth is the narrowest picker width that earns the
// running and current suffixes on a row.
const pickerSuffixMinWidth = 60

// pickerEntry is one row of the subagent picker.
type pickerEntry struct {
	// ID is the session ID the row navigates to.
	ID string
	// Label is the display text: the node title, else the ID.
	Label string
	// Title is the session title from the forest node.
	Title string
	// Status is "Running" while the entry runs, else empty.
	Status string
	// Current reports whether the entry is the current session.
	Current bool
	// Running reports whether the entry is still working.
	Running bool
	// Prefix is the tree indentation derived from the node depth.
	Prefix string
}

// pickerEntries builds the picker rows for the current session's
// family. It returns nil without a session or when the forest has no
// root for it. Hidden sessions never appear.
func (m *UI) pickerEntries() []pickerEntry {
	if m.session == nil {
		return nil
	}
	forest := m.sessionForest()
	root, ok := forest.Root(m.session.ID)
	if !ok {
		return nil
	}
	ids := forest.VisibleDescendants(root)
	if len(ids) == 0 {
		return nil
	}

	running := make(map[string]bool)
	if m.chat != nil {
		for i := range m.chat.Len() {
			item, ok := m.chat.MessageItemAt(i).(*chat.AgentToolMessageItem)
			if !ok {
				continue
			}
			childID, ok := item.ChildSessionID()
			if !ok {
				continue
			}
			status, ok := item.DispatchStatus()
			if !ok || !status.Running {
				continue
			}
			running[childID] = true
		}
	}

	var entries []pickerEntry
	for _, id := range ids {
		node := forest.ByID[id]
		if node == nil {
			continue
		}
		current := id == m.session.ID
		isRunning := running[id]
		if current && m.isAgentBusy() {
			isRunning = true
		}
		if !m.pickerShowAll && !current && !isRunning {
			continue
		}
		label := node.Title
		if label == "" {
			label = id
		}
		status := ""
		if isRunning {
			status = "Running"
		}
		prefix := strings.Repeat("  ", node.Depth)
		if node.Depth > 0 {
			prefix += "└ "
		}
		entries = append(entries, pickerEntry{
			ID:      id,
			Label:   label,
			Title:   node.Title,
			Status:  status,
			Current: current,
			Running: isRunning,
			Prefix:  prefix,
		})
	}
	return entries
}

// clampPickerSelection keeps the selection inside the current
// entries. A stale selection falls back to the current entry, else
// the first entry, else it clears.
func (m *UI) clampPickerSelection() {
	entries := m.pickerEntries()
	for _, e := range entries {
		if e.ID == m.pickerSelected {
			return
		}
	}
	for _, e := range entries {
		if e.Current {
			m.pickerSelected = e.ID
			return
		}
	}
	if len(entries) > 0 {
		m.pickerSelected = entries[0].ID
		return
	}
	m.pickerSelected = ""
}

// movePickerSelection moves the selection by dir rows through the
// current entries, clamped at either end without wrapping. A stale
// selection heals first via clampPickerSelection.
func (m *UI) movePickerSelection(dir int) {
	m.clampPickerSelection()
	entries := m.pickerEntries()
	if len(entries) == 0 {
		return
	}
	idx := -1
	for i, e := range entries {
		if e.ID == m.pickerSelected {
			idx = i
			break
		}
	}
	if idx < 0 {
		return
	}
	next := idx + dir
	if next < 0 {
		next = 0
	}
	if next > len(entries)-1 {
		next = len(entries) - 1
	}
	m.pickerSelected = entries[next].ID
}

// renderSubagentPicker renders the picker rows at the given width.
// At most pickerWindowSize entry rows show, windowed around the
// selection, plus muted more lines for the hidden rows either side.
// It returns an empty string when there are no entries.
func (m *UI) renderSubagentPicker(width int) string {
	if width <= 0 {
		return ""
	}
	m.clampPickerSelection()
	entries := m.pickerEntries()
	if len(entries) == 0 {
		return ""
	}

	selIdx := 0
	for i, e := range entries {
		if e.ID == m.pickerSelected {
			selIdx = i
			break
		}
	}
	start := 0
	if len(entries) > pickerWindowSize {
		start = selIdx - pickerWindowSize/2
		if start < 0 {
			start = 0
		}
		if maxStart := len(entries) - pickerWindowSize; start > maxStart {
			start = maxStart
		}
	}
	end := start + pickerWindowSize
	if end > len(entries) {
		end = len(entries)
	}

	t := m.com.Styles
	glyph := ensoHalf
	if !m.reduceMotion {
		glyph = subAgentSpinner(m.animClock.frame())
	}

	var lines []string
	if start > 0 {
		line := t.Resource.AdditionalText.Render(
			fmt.Sprintf("↑ %d more", start),
		)
		lines = append(lines, ansi.Truncate(line, width, "…"))
	}
	for _, e := range entries[start:end] {
		marker := "  "
		if e.ID == m.pickerSelected {
			marker = "▸ "
		}
		content := marker + e.Prefix
		if e.Running {
			content += glyph + " "
		}
		content += e.Label
		if width >= pickerSuffixMinWidth && e.Running {
			content += " · Running"
		}
		if width >= pickerSuffixMinWidth && e.Current {
			content += " · current"
		}
		style := t.Dialog.NormalItem
		if e.ID == m.pickerSelected {
			style = t.Dialog.SelectedItem
		}
		line := ansi.Truncate(style.Render(content), width, "…")
		lines = append(lines, line)
	}
	if below := len(entries) - end; below > 0 {
		line := t.Resource.AdditionalText.Render(
			fmt.Sprintf("↓ %d more", below),
		)
		lines = append(lines, ansi.Truncate(line, width, "…"))
	}
	return strings.Join(lines, "\n")
}
