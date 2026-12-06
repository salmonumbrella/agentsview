package rawparity

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/money"
)

func TestSessionAccountingSummariesDiffer(t *testing.T) {
	for _, field := range []string{"total", "peak", "has_total", "has_peak"} {
		t.Run(field, func(t *testing.T) {
			a, b := sample(), sample()
			switch field {
			case "total":
				b.Session.TotalOutputTokens = 17
			case "peak":
				b.Session.PeakContextTokens = 23
			case "has_total":
				b.Session.HasTotalOutputTokens = true
			case "has_peak":
				b.Session.HasPeakContextTokens = true
			}
			got, err := Compare(a, b)
			require.NoError(t, err)
			assert.Equal(t, []string{"usage"}, got.Differing)
		})
	}
}

func TestSessionUsageTotalAccountingDetailsDiffer(t *testing.T) {
	base := &db.SessionUsageTotal{
		Source: "claude-cost-state", SubagentScope: "included", Incomplete: true,
		Cost: &money.Money{Microdollars: 42},
		Models: []db.SessionUsageTotalModel{{
			Model: "claude-sonnet", InputTokens: 10, OutputTokens: 20,
			ReasoningTokens: 3, CacheCreationInputTokens: 4,
			CacheReadInputTokens: 5, WebSearchRequests: 1,
			Cost: &money.Money{Microdollars: 42},
		}},
	}
	for _, tc := range []struct {
		name   string
		change func(*db.SessionUsageTotal)
	}{
		{"source", func(v *db.SessionUsageTotal) { v.Source = "other" }},
		{"scope", func(v *db.SessionUsageTotal) { v.SubagentScope = "excluded" }},
		{"incomplete", func(v *db.SessionUsageTotal) { v.Incomplete = false }},
		{"cost", func(v *db.SessionUsageTotal) { v.Cost = &money.Money{Microdollars: 43} }},
		{"model", func(v *db.SessionUsageTotal) { v.Models[0].Model = "other-model" }},
		{"model_cost", func(v *db.SessionUsageTotal) { v.Models[0].Cost = &money.Money{Microdollars: 43} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := Snapshot{SessionTotal: base}
			b := Snapshot{SessionTotal: cloneSessionTotal(base)}
			tc.change(b.SessionTotal)
			got, err := Compare(a, b)
			require.NoError(t, err)
			assert.Equal(t, []string{"usage"}, got.Differing)
		})
	}

	got, err := Compare(Snapshot{}, Snapshot{SessionTotal: cloneSessionTotal(base)})
	require.NoError(t, err)
	assert.Equal(t, []string{"usage"}, got.Differing)

	reordered := cloneSessionTotal(base)
	reordered.Models = append(reordered.Models, db.SessionUsageTotalModel{Model: "another"})
	reordered.Models[0], reordered.Models[1] = reordered.Models[1], reordered.Models[0]
	got, err = Compare(Snapshot{SessionTotal: cloneSessionTotal(base)}, Snapshot{SessionTotal: reordered})
	require.NoError(t, err)
	assert.Equal(t, []string{"usage"}, got.Differing)
}

func cloneSessionTotal(in *db.SessionUsageTotal) *db.SessionUsageTotal {
	out := *in
	out.Models = append([]db.SessionUsageTotalModel(nil), in.Models...)
	if in.Cost != nil {
		cost := *in.Cost
		out.Cost = &cost
	}
	for i := range out.Models {
		if in.Models[i].Cost != nil {
			cost := *in.Models[i].Cost
			out.Models[i].Cost = &cost
		}
	}
	return &out
}
