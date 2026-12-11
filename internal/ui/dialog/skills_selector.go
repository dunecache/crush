package dialog

import (
	"fmt"
	"slices"
	"strings"

	"charm.land/bubbles/v2/help"
	"charm.land/bubbles/v2/key"
	"charm.land/bubbles/v2/textinput"
	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/commands"
	"github.com/charmbracelet/crush/internal/ui/common"
	"github.com/charmbracelet/crush/internal/ui/list"
	"github.com/charmbracelet/crush/internal/ui/styles"
	uv "github.com/charmbracelet/ultraviolet"
)

// SkillsSelectorID is the identifier for the skill selector dialog.
const SkillsSelectorID = "skill-selector"

// skillSelectorItem is one selectable skill in the selector list.
type skillSelectorItem struct {
	pickerRow
	cmd commands.CustomCommand
	t   *styles.Styles
}

var _ ListItem = (*skillSelectorItem)(nil)

// skillDisplayName returns the name a skill command shows and filters by.
func skillDisplayName(cmd commands.CustomCommand) string {
	if cmd.Skill != nil && cmd.Skill.Name != "" {
		return cmd.Skill.Name
	}
	if cmd.Name != "" {
		return cmd.Name
	}
	return cmd.ID
}

// Filter implements [list.FilterableItem].
func (i *skillSelectorItem) Filter() string {
	return skillDisplayName(i.cmd)
}

// ID returns the skill file path, falling back to the command ID.
func (i *skillSelectorItem) ID() string {
	if i.cmd.Skill != nil && i.cmd.Skill.SkillFilePath != "" {
		return i.cmd.Skill.SkillFilePath
	}
	return i.cmd.ID
}

// Render draws the skill name with its one-line description as info.
func (i *skillSelectorItem) Render(width int) string {
	info := ""
	if i.cmd.Skill != nil {
		info = strings.Join(strings.Fields(i.cmd.Skill.Description), " ")
	}
	return i.render(defaultListItemStyles(i.t), skillDisplayName(i.cmd), info, width)
}

// SkillsSelector is the /skills picker: a filterable list of
// user-invocable skills. Selecting one attaches its SKILL.md to the
// conversation, matching openCode's dialog-skill behavior.
type SkillsSelector struct {
	com        *common.Common
	help       help.Model
	list       *list.FilterableList
	input      textinput.Model
	breadcrumb string

	keyMap struct {
		Select   key.Binding
		Next     key.Binding
		Previous key.Binding
		UpDown   key.Binding
		Close    key.Binding
	}
}

var _ Dialog = (*SkillsSelector)(nil)

// NewSkillsSelector builds the selector from the skill commands among
// customCommands, sorted by display name.
func NewSkillsSelector(com *common.Common, customCommands []commands.CustomCommand) (*SkillsSelector, error) {
	if com == nil || com.Styles == nil {
		return nil, fmt.Errorf("NewSkillsSelector requires styles")
	}
	skills := make([]commands.CustomCommand, 0, len(customCommands))
	for _, cmd := range customCommands {
		if cmd.Skill != nil {
			skills = append(skills, cmd)
		}
	}
	slices.SortStableFunc(skills, func(a, b commands.CustomCommand) int {
		return strings.Compare(
			strings.ToLower(skillDisplayName(a)),
			strings.ToLower(skillDisplayName(b)))
	})

	s := &SkillsSelector{com: com}
	items := make([]list.FilterableItem, len(skills))
	for i, cmd := range skills {
		items[i] = &skillSelectorItem{pickerRow: newPickerRow(), cmd: cmd, t: com.Styles}
	}
	s.list = list.NewFilterableList(items...)
	s.list.Focus()
	s.list.SetSelected(0)

	s.input = textinput.New()
	s.input.SetVirtualCursor(false)
	s.input.Placeholder = "Search skills"
	s.input.SetStyles(com.Styles.TextInput)
	s.input.Focus()

	helpModel := help.New()
	helpModel.Styles = com.Styles.DialogHelpStyles()
	s.help = helpModel

	s.keyMap.Select = key.NewBinding(
		key.WithKeys("enter", "tab", "ctrl+y"),
		key.WithHelp("enter", "select"),
	)
	s.keyMap.Next = key.NewBinding(
		key.WithKeys("down", "ctrl+n"),
		key.WithHelp("↓", "next item"),
	)
	s.keyMap.Previous = key.NewBinding(
		key.WithKeys("up", "ctrl+p"),
		key.WithHelp("↑", "previous item"),
	)
	s.keyMap.UpDown = upDownKey("choose")
	s.keyMap.Close = CloseKey
	return s, nil
}

// ID implements Dialog.
func (s *SkillsSelector) ID() string {
	return SkillsSelectorID
}

// Items returns the currently visible (filtered) skill commands.
func (s *SkillsSelector) Items() []commands.CustomCommand {
	filtered := s.list.FilteredItems()
	out := make([]commands.CustomCommand, 0, len(filtered))
	for _, item := range filtered {
		if sel, ok := item.(*skillSelectorItem); ok {
			out = append(out, sel.cmd)
		}
	}
	return out
}

// Query sets the filter text the way typing it would.
func (s *SkillsSelector) Query(q string) {
	s.input.SetValue(q)
	s.list.SetFilter(q)
	s.list.ScrollToTop()
	s.list.SetSelected(0)
}

// HasAttachAction reports whether enter would attach a skill right now.
func (s *SkillsSelector) HasAttachAction() bool {
	return s.selectedItem() != nil
}

// selectedItem returns the highlighted row, or nil when none is visible.
func (s *SkillsSelector) selectedItem() *skillSelectorItem {
	item := s.list.SelectedItem()
	if item == nil {
		return nil
	}
	sel, _ := item.(*skillSelectorItem)
	return sel
}

// HandleMsg implements Dialog.
func (s *SkillsSelector) HandleMsg(msg tea.Msg) Action {
	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		switch {
		case key.Matches(msg, s.keyMap.Close):
			return ActionClose{}
		case key.Matches(msg, s.keyMap.Previous):
			s.list.Focus()
			if s.list.IsSelectedFirst() {
				s.list.SelectLast()
			} else {
				s.list.SelectPrev()
			}
			s.list.ScrollToSelected()
		case key.Matches(msg, s.keyMap.Next):
			s.list.Focus()
			if s.list.IsSelectedLast() {
				s.list.SelectFirst()
			} else {
				s.list.SelectNext()
			}
			s.list.ScrollToSelected()
		case key.Matches(msg, s.keyMap.Select):
			if sel := s.selectedItem(); sel != nil && sel.cmd.Skill != nil {
				return ActionAttachSkill{ID: sel.cmd.Skill.SkillFilePath, Name: sel.cmd.Skill.Name}
			}
		default:
			prevValue := s.input.Value()
			var cmd tea.Cmd
			s.input, cmd = s.input.Update(msg)
			if s.input.Value() != prevValue {
				s.list.SetFilter(s.input.Value())
				s.list.ScrollToTop()
				s.list.SetSelected(0)
			}
			return ActionCmd{cmd}
		}
	}
	return nil
}

// Cursor returns the filter input cursor relative to the dialog.
func (s *SkillsSelector) Cursor() *tea.Cursor {
	return InputCursor(s.com.Styles, s.input.Cursor())
}

// SetBreadcrumb implements [BreadcrumbSink].
func (s *SkillsSelector) SetBreadcrumb(trail string) {
	s.breadcrumb = trail
}

// DialogTitle implements [TitledDialog].
func (s *SkillsSelector) DialogTitle() string { return "Skills" }

// ShortHelp implements [help.KeyMap].
func (s *SkillsSelector) ShortHelp() []key.Binding {
	return dialogHelp(s.keyMap.Select, s.keyMap.Close, s.keyMap.UpDown)
}

// FullHelp implements [help.KeyMap].
func (s *SkillsSelector) FullHelp() [][]key.Binding {
	return [][]key.Binding{{s.keyMap.Select, s.keyMap.Close, s.keyMap.UpDown}}
}

// Draw implements Dialog.
func (s *SkillsSelector) Draw(scr uv.Screen, area uv.Rectangle) *tea.Cursor {
	t := s.com.Styles
	f := newPickerFrame(t, area, defaultDialogMaxWidth, defaultDialogHeight, &s.input, &s.help, s)
	f.Breadcrumb = s.breadcrumb
	f.Title = "Skills"
	f.addInput()
	cur := s.Cursor()
	msg := emptyNoMatches
	if len(s.list.Items()) == 0 {
		msg = "No skills available"
	}
	f.addList(s.list, len(s.list.FilteredItems()) == 0, msg, nil)
	view := f.Render()
	DrawCenterCursor(scr, area, view, cur)
	return cur
}
