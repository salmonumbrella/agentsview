package dbtest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

// SeedRecallHistory leaves one transcript snapshot and one live extraction
// in the same session. Both must lose their text on privacy retraction.
func SeedRecallHistory(t *testing.T, d *db.DB) {
	t.Helper()
	ctx := t.Context()
	SeedSession(t, d, "source", "project")
	_, err := d.EnsureExtractGeneration(ctx, db.ExtractGeneration{Fingerprint: "generation", Model: "model", Segmenter: "turns-v1"})
	require.NoError(t, err)
	for _, id := range []string{"previous", "live"} {
		_, err = d.UpsertExtractProgress(ctx, db.ExtractProgressUpsert{
			SessionID: "source", Fingerprint: "generation", ContentDigest: id, UnitsTotal: 1, StampedAt: time.Now(),
		})
		require.NoError(t, err)
		_, err = d.InsertExtractedRecallEntries(ctx, []db.RecallEntry{{
			ID: id, SourceSessionID: "source", SourceRunID: "generation", Type: "fact",
			ReviewState: "unreviewed_auto", Status: "accepted", Title: "sensitive title", Body: "sensitive body",
		}})
		require.NoError(t, err)
	}
}

func RetractRecallHistory(t *testing.T, d *db.DB) {
	t.Helper()
	require.NoError(t, d.SoftDeleteSession(t.Context(), "source"))
	_, removed, err := d.ReconcileIneligibleExtractSessions(t.Context(), time.Time{})
	require.NoError(t, err)
	require.Equal(t, 1, removed)
}
