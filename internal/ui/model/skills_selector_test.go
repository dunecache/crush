package model

import (
	"testing"

	"github.com/charmbracelet/crush/internal/ui/dialog"
	"github.com/stretchr/testify/require"
)

func TestOpenSkillSelectorOpensDialog(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	cmd := m.openSkillsSelectorDialog()
	require.Nil(t, cmd)
	require.NotNil(t, m.dialog.Dialog(dialog.SkillsSelectorID))
}

func TestAttachSkillClosesPaletteBelowSelector(t *testing.T) {
	t.Parallel()
	m := newNavTestUI(t)
	_ = m.openCommandsDialog()
	require.True(t, m.dialog.ContainsDialog(dialog.CommandsID))
	_ = m.openSkillsSelectorDialog()
	require.True(t, m.dialog.ContainsDialog(dialog.SkillsSelectorID))

	_ = m.applyAction(dialog.ActionAttachSkill{
		ID:   "/skills/plan/SKILL.md",
		Name: "plan",
	})
	require.False(t, m.dialog.ContainsDialog(dialog.SkillsSelectorID),
		"attaching closes the selector")
	require.False(t, m.dialog.ContainsDialog(dialog.CommandsID),
		"attaching must not resurrect the palette below the selector")
}
