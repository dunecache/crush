package dialog

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/crush/internal/commands"
	"github.com/charmbracelet/crush/internal/skills"
	"github.com/charmbracelet/crush/internal/ui/common"
	"github.com/charmbracelet/crush/internal/ui/styles"
	"github.com/stretchr/testify/require"
)

func newSkillsSelectorForTest(t *testing.T, cmds []commands.CustomCommand) *SkillsSelector {
	t.Helper()
	s := styles.CharmtonePantera()
	com := &common.Common{Styles: &s}
	d, err := NewSkillsSelector(com, cmds)
	require.NoError(t, err)
	return d
}

func skillCommandsForTest() []commands.CustomCommand {
	return []commands.CustomCommand{
		{ID: "plan", Name: "plan", Skill: &skills.Skill{Name: "plan", SkillFilePath: "/skills/plan/SKILL.md"}},
		{ID: "review", Name: "review", Skill: &skills.Skill{Name: "review", SkillFilePath: "/skills/review/SKILL.md"}},
		{ID: "deploy", Name: "deploy"},
	}
}

func TestSkillSelectorAttachesSelectedSkill(t *testing.T) {
	t.Parallel()
	d := newSkillsSelectorForTest(t, skillCommandsForTest())
	require.Len(t, d.Skills(), 2)
	action := d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
	attach, ok := action.(ActionAttachSkill)
	require.True(t, ok)
	require.Equal(t, "/skills/plan/SKILL.md", attach.ID)
	require.Equal(t, "plan", attach.Name)
}

func TestSkillSelectorDownThenEnterAttachesSecondSkill(t *testing.T) {
	t.Parallel()
	d := newSkillsSelectorForTest(t, skillCommandsForTest())
	require.Nil(t, d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyDown}))
	action := d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
	attach, ok := action.(ActionAttachSkill)
	require.True(t, ok)
	require.Equal(t, "/skills/review/SKILL.md", attach.ID)
	require.Equal(t, "review", attach.Name)
}

func TestSkillSelectorFiltersAsYouType(t *testing.T) {
	t.Parallel()
	d := newSkillsSelectorForTest(t, skillCommandsForTest())
	for _, r := range "rev" {
		d.HandleMsg(tea.KeyPressMsg{Code: r, Text: string(r)})
	}
	require.Len(t, d.filtered, 1)
	action := d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
	attach, ok := action.(ActionAttachSkill)
	require.True(t, ok)
	require.Equal(t, "review", attach.Name)
}

func TestSkillSelectorFilterAcceptsJAndK(t *testing.T) {
	t.Parallel()
	cmds := []commands.CustomCommand{
		{ID: "book", Name: "book", Skill: &skills.Skill{Name: "book", SkillFilePath: "/skills/book/SKILL.md"}},
		{ID: "journal", Name: "journal", Skill: &skills.Skill{Name: "journal", SkillFilePath: "/skills/journal/SKILL.md"}},
		{ID: "plan", Name: "plan", Skill: &skills.Skill{Name: "plan", SkillFilePath: "/skills/plan/SKILL.md"}},
	}
	for _, query := range []string{"book", "journal"} {
		d := newSkillsSelectorForTest(t, cmds)
		for _, r := range query {
			d.HandleMsg(tea.KeyPressMsg{Code: r, Text: string(r)})
		}
		require.Equal(t, query, d.input.Value(), "j and k must reach the filter input, not move the cursor")
		require.Len(t, d.filtered, 1, "typing %q must filter to its skill", query)
		action := d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
		attach, ok := action.(ActionAttachSkill)
		require.True(t, ok)
		require.Equal(t, query, attach.Name)
	}
}

func TestSkillSelectorEmptyState(t *testing.T) {
	t.Parallel()
	d := newSkillsSelectorForTest(t, nil)
	require.Empty(t, d.Skills())
	require.Nil(t, d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter}))
	drawFits(t, d, 40, 12)
}

func TestSkillSelectorFitsSmallTerminal(t *testing.T) {
	t.Parallel()
	d := newSkillsSelectorForTest(t, skillCommandsForTest())
	drawFits(t, d, 40, 12)
	drawFits(t, d, 30, 8)
}
