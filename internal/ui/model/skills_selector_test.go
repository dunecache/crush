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
