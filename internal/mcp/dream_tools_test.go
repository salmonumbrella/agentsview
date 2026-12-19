package mcp

import (
	"encoding/json/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/service"
)

func TestDreamTools(t *testing.T) {
	d := dbtest.OpenTestDB(t)
	for _, seed := range []struct{ machine, date string }{
		{"machine-a", "2026-01-01"}, {"machine-b", "2026-01-02"},
	} {
		require.NoError(t, d.SaveDreamDigest(t.Context(), dream.Digest{
			Machine: seed.machine, Date: seed.date, Timezone: "UTC", Model: "fixture", BuiltAt: fixedNow,
			Findings: []dream.Finding{{Candidate: dream.Candidate{ID: seed.machine}, Decision: "skipped"}},
		}))
	}
	srv := newServer(ServeOptions{Service: service.NewDirectBackend(d, nil), Now: func() time.Time { return fixedNow }})
	st, ct := newInMemoryPair(t, srv)
	t.Cleanup(func() {
		require.NoError(t, ct.Close())
		require.NoError(t, st.Wait())
	})

	for _, tool := range []string{ToolGetDreamDigest, ToolListDreamFindings} {
		t.Run(tool, func(t *testing.T) {
			res, err := ct.CallTool(t.Context(), callParams(tool, map[string]any{}))
			require.NoError(t, err)
			require.True(t, res.IsError, "machine is required by the input schema")

			res, err = ct.CallTool(t.Context(), callParams(tool, map[string]any{"machine": "machine-a"}))
			require.NoError(t, err)
			require.False(t, res.IsError)
			b, err := json.Marshal(res.StructuredContent)
			require.NoError(t, err)
			var out service.DreamFindings
			require.NoError(t, json.Unmarshal(b, &out))
			require.Equal(t, "machine-a", out.Machine)
			require.Equal(t, "2026-01-01", out.Date)
			require.Len(t, out.Findings, 1)
			require.Equal(t, "machine-a", out.Findings[0].Candidate.ID)
		})
	}
}
