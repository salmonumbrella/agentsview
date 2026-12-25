package dbtest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

// SeedSessionExclusions covers each default category and continuation membership.
func SeedSessionExclusions(t *testing.T, d *db.DB) {
	t.Helper()
	for _, id := range []string{"visible", "one-shot", "automated", "child", "continuation", "peer-pair", "peer-single"} {
		SeedSession(t, d, id, "exclusions", func(s *db.Session) {
			s.MessageCount, s.UserMessageCount = 3, 3
			s.Machine = "exclusion-machine"
			s.StartedAt, s.EndedAt = new("2024-01-01T00:00:00Z"), new("2024-01-01T00:00:00Z")
			s.PRLinks = []db.PRLink{AnnotatedPRLink("example/project", 1)}
			if id == "one-shot" || id == "automated" {
				s.UserMessageCount = 1
			}
			switch id {
			case "peer-pair":
				s.UserMessageCount, s.PeerMessageCount = 0, 2
				s.Agent, s.GitBranch = "codebuddy", "peer-pair-branch"
			case "peer-single":
				s.UserMessageCount, s.PeerMessageCount = 0, 1
				s.Agent, s.GitBranch = "cowork", "peer-single-branch"
			}
			if id == "automated" {
				s.IsAutomated, s.SessionKind = true, "roborev"
			}
			if id == "child" || id == "continuation" {
				s.ParentSessionID = new("visible")
				s.RelationshipType = "subagent"
				if id == "continuation" {
					s.RelationshipType = id
				} else {
					s.ParentSessionID = new("one-shot")
					s.UserMessageCount = 1
					s.IsAutomated, s.SessionKind = true, "roborev"
				}
			}
		})
		_, err := d.SetSessionLabels(t.Context(), id, []string{"exclusion-label"})
		require.NoError(t, err)
	}
}

// AssertSessionExclusionCounts checks literal counts through each store's list path.
func AssertSessionExclusionCounts(t *testing.T, store db.Store) {
	t.Helper()
	for _, tc := range []struct {
		name                                string
		change                              func(*db.SessionFilter)
		total, oneShot, automated, children int
	}{
		{"defaults", func(*db.SessionFilter) {}, 3, 2, 1, 1},
		{"include one-shot", func(f *db.SessionFilter) { f.ExcludeOneShot = false }, 5, 0, 1, 1},
		{"include automated", func(f *db.SessionFilter) { f.ExcludeAutomated = false }, 4, 2, 0, 1},
		{"tree", func(f *db.SessionFilter) { f.IncludeChildren = true }, 3, 2, 1, 1},
		{"label with child summary", func(f *db.SessionFilter) { f.Labels = []string{"exclusion-label"} }, 7, 0, 0, 0},
		{"label explicit one-shot", func(f *db.SessionFilter) {
			f.ExclusionCounts = new(false)
			f.Labels = []string{"exclusion-label"}
			f.OneShotFilterSet = true
		}, 3, 4, 0, 0},
		{"label explicit automated", func(f *db.SessionFilter) {
			f.ExclusionCounts = new(false)
			f.Labels = []string{"exclusion-label"}
			f.AutomatedFilterSet = true
		}, 5, 0, 2, 0},
		{"pull request", func(f *db.SessionFilter) {
			f.ExclusionCounts = new(false)
			f.PR = db.PRFilter{Repository: "example/project", Number: 1}
		}, 7, 0, 0, 0},
		{"explicit IDs", func(f *db.SessionFilter) { f.IDs = []string{"visible", "one-shot", "automated"} }, 3, 0, 0, 0},
		{"explicit IDs one-shot", func(f *db.SessionFilter) {
			f.IDs = []string{"visible", "one-shot", "automated"}
			f.OneShotFilterSet = true
		}, 2, 1, 0, 0},
		{"explicit IDs automated", func(f *db.SessionFilter) {
			f.IDs = []string{"visible", "one-shot", "automated"}
			f.AutomatedFilterSet = true
		}, 2, 0, 1, 0},
		{"restricted", func(f *db.SessionFilter) {
			f.Machine = "exclusion-machine"
			f.Date = "2024-01-01"
			f.OrderBy = "id"
			f.Descending = new(false)
		}, 3, 2, 1, 1},
		{"nothing hidden", func(f *db.SessionFilter) { f.SessionID = "continuation" }, 1, 0, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := db.SessionFilter{Project: "exclusions", ExcludeOneShot: true, ExcludeAutomated: true, ExclusionCounts: new(true), Limit: 1}
			tc.change(&f)
			page, err := store.ListSessions(t.Context(), f)
			require.NoError(t, err)
			assert.Equal(t, tc.total, page.Total)
			require.NotNil(t, page.ExclusionCounts)
			assert.Equal(t, &db.SessionExclusionCounts{OneShot: tc.oneShot, Automated: tc.automated, Children: tc.children}, page.ExclusionCounts)
		})
	}

	// Two peer messages keep a session in the filter lists; one does not.
	t.Run("filter lists", func(t *testing.T) {
		projects, err := store.GetProjects(t.Context(), true, true)
		require.NoError(t, err)
		assert.Equal(t, []db.ProjectInfo{{Name: "exclusions", SessionCount: 3}}, projects)
		agents, err := store.GetAgents(t.Context(), true, true)
		require.NoError(t, err)
		assert.ElementsMatch(t, []db.AgentInfo{{Name: "claude", SessionCount: 2}, {Name: "codebuddy", SessionCount: 1}}, agents)
		branches, err := store.GetBranches(t.Context(), true, true)
		require.NoError(t, err)
		var listed []string
		for _, branch := range branches {
			listed = append(listed, branch.Branch)
		}
		assert.ElementsMatch(t, []string{"", "peer-pair-branch"}, listed)
		names, err := store.SearchBranchNames(t.Context(), db.BranchQuery{ExcludeOneShot: true, ExcludeAutomated: true, Limit: 10})
		require.NoError(t, err)
		assert.ElementsMatch(t, []db.BranchOption{{Branch: ""}, {Branch: "peer-pair-branch"}}, names.Branches)
	})

	t.Run("explicit child ID", func(t *testing.T) {
		page, err := store.ListSessions(t.Context(), db.SessionFilter{Project: "exclusions", IDs: []string{"child"}, ExcludeOneShot: true, ExcludeAutomated: true, ExclusionCounts: new(true), Limit: 1})
		require.NoError(t, err)
		require.Len(t, page.Sessions, 1)
		assert.Equal(t, "child", page.Sessions[0].ID)
		assert.Equal(t, 1, page.Total)
		assert.Equal(t, &db.SessionExclusionCounts{}, page.ExclusionCounts)
	})

	t.Run("cursor page", func(t *testing.T) {
		f := db.SessionFilter{Project: "exclusions", ExcludeOneShot: true, ExcludeAutomated: true, ExclusionCounts: new(true), Limit: 1}
		page, err := store.ListSessions(t.Context(), f)
		require.NoError(t, err)
		require.NotEmpty(t, page.NextCursor)
		f.Cursor = page.NextCursor
		next, err := store.ListSessions(t.Context(), f)
		require.NoError(t, err)
		assert.Nil(t, next.ExclusionCounts)
	})

	t.Run("fully included", func(t *testing.T) {
		page, err := store.ListSessions(t.Context(), db.SessionFilter{Project: "exclusions", IncludeChildren: true, ExclusionCounts: new(true)})
		require.NoError(t, err)
		assert.Equal(t, 7, page.Total)
		assert.Nil(t, page.ExclusionCounts)
	})
}
