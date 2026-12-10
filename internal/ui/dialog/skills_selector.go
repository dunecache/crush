package dialog

import (
	"errors"
	"strings"

	"charm.land/bubbles/v2/help"
	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/crush/internal/commands"
	"github.com/charmbracelet/crush/internal/ui/common"
	uv "github.com/charmbracelet/ultraviolet"
)

// SkillsSelectorID is the identifier for the skill selector dialog.
const SkillsSelectorID = "skill-selector"

// SkillsSelector lets the user pick a skill to attach to the conversation.
type SkillsSelector struct {
	toggleWindow
	com      *common.Common
	help     help.Model
	input    textinput.Model
	skills   []commands.CustomCommand
	filtered []commands.CustomCommand
	width    int
	keyMap   struct {
		Select key.Binding
		Up     key.Binding
		Down   key.Binding
		UpDown key.Binding
		Close  key.Binding
	}
}

var _ Dialog = (*SkillsSelector)(nil)

// NewSkillsSelector creates a new skill selector dialog. Only commands
// carrying a skill are kept, in the given order.
func NewSkillsSelector(com *common.Common, customCommands []commands.CustomCommand) (*SkillsSelector, error) {
	if com == nil {
		return nil, errors.New("skill selector needs a common context")
	}
	if com.Styles == nil {
		return nil, errors.New("skill selector needs styles")
	}
	skills := make([]commands.CustomCommand, 0, len(customCommands))
	for _, cmd := range customCommands {
		if cmd.Skill != nil {
			skills = append(skills, cmd)
		}
	}
	d := &SkillsSelector{
		toggleWindow: toggleWindow{maxRows: maxVisibleToggleRows},
		com:          com,
		skills:       skills,
		filtered:     skills,
	}
	d.help = help.New()
	d.help.Styles = com.Styles.DialogHelpStyles()

	d.input = textinput.New()
	d.input.SetVirtualCursor(false)
	d.input.Placeholder = "Type to filter"
	d.input.SetStyles(com.Styles.TextInput)
	d.input.Focus()

	d.keyMap.Select = key.NewBinding(
		key.WithKeys("enter"),
		key.WithHelp("enter", "attach"),
	)
	// Arrows only: j/k must reach the filter input while it is focused.
	d.keyMap.Up = key.NewBinding(
		key.WithKeys("up"),
		key.WithHelp("↑", "up"),
	)
	d.keyMap.Down = key.NewBinding(
		key.WithKeys("down"),
		key.WithHelp("↓", "down"),
	)
	d.keyMap.UpDown = upDownKey("choose")
	d.keyMap.Close = CloseKey
	return d, nil
}

// ID implements Dialog.
func (d *SkillsSelector) ID() string {
	return SkillsSelectorID
}

// Skills returns the unfiltered skill commands.
func (d *SkillsSelector) Skills() []commands.CustomCommand {
	return d.skills
}

// HandleMsg implements Dialog.
func (d *SkillsSelector) HandleMsg(msg tea.Msg) Action {
	msgKey, ok := msg.(tea.KeyPressMsg)
	if !ok {
		return nil
	}
	switch {
	case key.Matches(msgKey, d.keyMap.Close):
		return ActionClose{}
	case key.Matches(msgKey, d.keyMap.Up):
		d.cursorUp(len(d.filtered))
	case key.Matches(msgKey, d.keyMap.Down):
		d.cursorDown(len(d.filtered))
	case key.Matches(msgKey, d.keyMap.Select):
		if d.cursor < 0 || d.cursor >= len(d.filtered) {
			return nil
		}
		skill := d.filtered[d.cursor].Skill
		return ActionAttachSkill{ID: skill.SkillFilePath, Name: skill.Name}
	default:
		prevValue := d.input.Value()
		var cmd tea.Cmd
		d.input, cmd = d.input.Update(msgKey)
		if d.input.Value() != prevValue {
			d.refilter(d.input.Value())
		}
		return ActionCmd{cmd}
	}
	return nil
}

// refilter narrows the visible skills to names containing query,
// case-insensitively, and resets the cursor to the first match.
func (d *SkillsSelector) refilter(query string) {
	filtered := make([]commands.CustomCommand, 0, len(d.skills))
	lower := strings.ToLower(query)
	for _, cmd := range d.skills {
		if strings.Contains(strings.ToLower(cmd.Skill.Name), lower) {
			filtered = append(filtered, cmd)
		}
	}
	d.filtered = filtered
	d.cursor = 0
	d.offset = 0
}

// Draw implements Dialog.
func (d *SkillsSelector) Draw(scr uv.Screen, area uv.Rectangle) *tea.Cursor {
	t := d.com.Styles
	frame := t.Dialog.View.GetHorizontalFrameSize()
	d.width = max(0, min(defaultDialogMaxWidth, area.Dx()-frame))
	content := d.fit(len(d.filtered), area.Dy(), func() string {
		return d.dialogContent()
	})
	cur := d.inputCursor()
	DrawCenterCursor(scr, area, content, cur)
	return cur
}

// inputCursor returns the filter input's cursor offset for its place
// directly under the title, padded one column like the rows below it.
func (d *SkillsSelector) inputCursor() *tea.Cursor {
	t := d.com.Styles
	cur := d.input.Cursor()
	if cur == nil {
		return nil
	}
	cur.X += t.Dialog.View.GetBorderLeftSize() +
		t.Dialog.View.GetPaddingLeft() + 1
	cur.Y += t.Dialog.View.GetBorderTopSize() +
		t.Dialog.View.GetPaddingTop() +
		t.Dialog.Title.GetVerticalFrameSize() + 1
	return cur
}

// dialogContent renders the selector dialog: title, filter
// input, skill rows, and help footer.
func (d *SkillsSelector) dialogContent() string {
	t := d.com.Styles
	innerWidth := max(0, d.width-t.Dialog.View.GetHorizontalFrameSize())
	rc := NewRenderContext(t, d.width)
	rc.Title = "Attach Skill"
	sizeDialogInput(t, &d.input, innerWidth)
	rc.AddPart(lipgloss.NewStyle().Padding(0, 1).Render(d.input.View()))
	rc.AddPart(d.listContent(innerWidth))
	rc.Help = renderDialogHelp(t, &d.help, d, innerWidth)
	return rc.Render()
}

// listContent renders the visible skill rows, or the empty state.
func (d *SkillsSelector) listContent(innerWidth int) string {
	t := d.com.Styles
	if len(d.filtered) == 0 {
		return toggleEmptyState(t, "No skills available", innerWidth)
	}

	first, visible := d.span(len(d.filtered))
	last := min(len(d.filtered), first+visible)
	// Rows are padded one column each side; reserve the scrollbar
	// column when scrolling.
	rowWidth := max(0, innerWidth-2)
	if len(d.filtered) > visible {
		rowWidth = max(0, rowWidth-scrollbarColumnWidth)
	}

	lines := make([]string, 0, visible)
	for i := first; i < last; i++ {
		skill := d.filtered[i].Skill
		name, status := fitToggleRow(skill.Name, skill.Description, rowWidth)
		gap := strings.Repeat(" ", max(1, rowWidth-2-lipgloss.Width(name)-lipgloss.Width(status)))
		if i == d.cursor {
			// Plain text, so styled parts cannot reset the
			// selection background mid-row.
			lines = append(lines, t.Dialog.SelectedItem.Render("  "+name+gap+status))
			continue
		}
		line := "  " + t.Dialog.NormalItem.UnsetPadding().Render(name) + gap + status
		lines = append(lines, lipgloss.NewStyle().Padding(0, 1).Render(line))
	}
	return joinToggleRows(t, lines, len(d.filtered), visible, first)
}

// FullHelp implements help.KeyMap.
func (d *SkillsSelector) FullHelp() [][]key.Binding {
	return [][]key.Binding{d.ShortHelp()}
}

// ShortHelp implements help.KeyMap.
func (d *SkillsSelector) ShortHelp() []key.Binding {
	return dialogHelp(d.keyMap.Select, d.keyMap.Close, d.keyMap.UpDown)
}
