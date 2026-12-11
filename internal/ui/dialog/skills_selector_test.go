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

// newSkillSelectorForTest builds a selector over the given commands with
// the default theme, mirroring newSkillsTogglesForTest.
func newSkillSelectorForTest(customCommands []commands.CustomCommand) *SkillsSelector {
	sty := styles.CharmtonePantera()
	com := &common.Common{Styles: &sty}
	d, err := NewSkillsSelector(com, customCommands)
	if err != nil {
		panic(err)
	}
	return d
}

func TestSkillSelectorAttachesSelectedSkill(t *testing.T) {
	t.Parallel()
	d := newSkillSelectorForTest([]commands.CustomCommand{
		{ID: "plan", Name: "plan", Skill: &skills.Skill{Name: "plan", SkillFilePath: "/skills/plan/SKILL.md"}},
		{ID: "review", Name: "review", Skill: &skills.Skill{Name: "review", SkillFilePath: "/skills/review/SKILL.md"}},
		{ID: "deploy", Name: "deploy"}, // not a skill: excluded
	})
	require.Len(t, d.Items(), 2)
	action := d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter})
	attach, ok := action.(ActionAttachSkill)
	require.True(t, ok)
	require.Equal(t, "/skills/plan/SKILL.md", attach.ID)
	require.Equal(t, "plan", attach.Name)
}

func TestSkillSelectorFiltersAsYouType(t *testing.T) {
	t.Parallel()
	d := newSkillSelectorForTest([]commands.CustomCommand{
		{ID: "plan", Name: "plan", Skill: &skills.Skill{Name: "plan"}},
		{ID: "review", Name: "review", Skill: &skills.Skill{Name: "review"}},
	})
	d.Query("rev")
	require.Len(t, d.Items(), 1)
	require.Equal(t, "review", d.Items()[0].Skill.Name)
	require.True(t, d.HasAttachAction())
}

func TestSkillSelectorEmptyState(t *testing.T) {
	t.Parallel()
	d := newSkillSelectorForTest(nil)
	require.Empty(t, d.Items())
	require.False(t, d.HasAttachAction())
	require.Nil(t, d.HandleMsg(tea.KeyPressMsg{Code: tea.KeyEnter}))
}
