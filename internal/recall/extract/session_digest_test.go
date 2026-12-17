package extract

import (
	"database/sql"
	"encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/secrets"
	"go.kenn.io/agentsview/internal/service"
)

func digestSession(t *testing.T, d *db.DB, id string, tail db.Message) {
	t.Helper()
	seedSession(t, d, id, []db.Message{
		{Role: "user", Content: "Build a release candidate."},
		{Role: "assistant", Content: "Built the binary."},
		{Role: "user", Content: "What remains to ship it?"},
		tail,
	}, func(s *db.Session) { s.UserMessageCount = 2 })
}

func TestSessionDigest(t *testing.T) {
	ctx := t.Context()
	d := newTestArchive(t)
	digestSession(t, d, "release", db.Message{Role: "assistant", Content: "The signature is missing."})
	server, calls := modelServer(t, func(text string, _ int) (int, string) {
		if strings.Contains(text, "Build a release") && strings.Contains(text, "signature") {
			return http.StatusOK, completionBody(t, `{"body":"Built the release. Signing remains."}`)
		}
		return http.StatusOK, completionBody(t, entriesJSON(t))
	})
	m := newManager(t, d, server.URL, nil)
	_, err := m.RunPass(ctx, PassOptions{})
	require.NoError(t, err)
	before := len(calls.all())
	m = newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true })
	for range 2 {
		_, err = m.RunPass(ctx, PassOptions{})
		require.NoError(t, err)
	}
	require.Len(t, calls.all(), before+1)
	got, err := d.SessionDigest(ctx, "release")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "model", got.Source)
	assert.Equal(t, 3, got.CoversThroughOrdinal)
	assert.Equal(t, "Built the release. Signing remains.", got.Body)
	require.NotEmpty(t, got.CreatedAt)
	data, err := json.Marshal(service.SessionDetail{Digest: got})
	require.NoError(t, err)
	var detail service.SessionDetail
	require.NoError(t, json.Unmarshal(data, &detail))
	assert.Equal(t, got, detail.Digest)
	require.NoError(t, d.ReplaceSessionSecretFindings(ctx, "release", nil, 1, secrets.RulesVersion()))
	got, err = d.SessionDigest(ctx, "release")
	require.NoError(t, err)
	assert.Nil(t, got)
	_, _, err = d.ReconcileIneligibleExtractSessions(ctx, time.Time{})
	require.NoError(t, err)
	require.NoError(t, d.ReplaceSessionSecretFindings(ctx, "release", nil, 0, secrets.RulesVersion()))
	got, err = d.SessionDigest(ctx, "release")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestSessionDigestSourcesAndGrowth(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct{ name, raw string }{
		{"empty", ""}, {"blank", `{"body":" "}`}, {"long", `{"body":"` + strings.Repeat("x", 300) + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := newTestArchive(t)
			digestSession(t, d, "ship", db.Message{Role: "assistant", Content: "Built a candidate.", IsCompactBoundary: true})
			server, calls := modelServer(t, func(text string, _ int) (int, string) {
				if strings.Contains(text, "user: Build") {
					return http.StatusOK, completionBody(t, tc.raw)
				}
				return http.StatusOK, completionBody(t, entriesJSON(t))
			})
			m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true })
			_, err := m.RunPass(ctx, PassOptions{})
			require.NoError(t, err)
			got, err := d.SessionDigest(ctx, "ship")
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, "compaction", got.Source)
			assert.Equal(t, "Built a candidate.", got.Body)
			for _, call := range calls.all() {
				assert.NotContains(t, requestText(t, call, "user"), "user: Build")
			}
			growSession(t, d, "ship", []db.Message{{Role: "assistant", Content: "Signing is pending."}}, 4)
			stale, err := d.SessionDigest(ctx, "ship")
			require.NoError(t, err)
			assert.Nil(t, stale)
			_, err = m.RunPass(ctx, PassOptions{Full: true})
			require.NoError(t, err)
			next, err := d.SessionDigest(ctx, "ship")
			require.NoError(t, err)
			require.NotNil(t, next)
			assert.NotEqual(t, got.TranscriptRevision, next.TranscriptRevision)
			assert.Equal(t, 4, next.CoversThroughOrdinal)
			assert.Equal(t, "fallback", next.Source)
			assert.Equal(t, "Build a release candidate.\nSigning is pending.", next.Body)
			require.NoError(t, d.DeleteSession(ctx, "ship"))
			var count int
			require.NoError(t, d.Update(ctx, func(tx *sql.Tx) error {
				return tx.QueryRowContext(ctx, "SELECT count(*) FROM session_digests").Scan(&count)
			}))
			assert.Zero(t, count)
		})
	}
}

func TestSessionDigestEligibility(t *testing.T) {
	ctx := t.Context()
	d := newTestArchive(t)
	for _, id := range []string{"automated", "recent", "candidate", "one-shot"} {
		seedSession(t, d, id, turnMessages("start", "stop"), func(s *db.Session) {
			s.UserMessageCount = 2
			switch id {
			case "automated":
				s.IsAutomated = true
			case "recent":
				stamp := time.Now().UTC().Format(time.RFC3339Nano)
				s.EndedAt = &stamp
			case "one-shot":
				s.UserMessageCount = 1
			}
		})
	}
	require.NoError(t, d.ReplaceSessionSecretFindings(ctx, "candidate", []db.SecretFinding{{
		SessionID: "candidate", RuleName: "jwt", Confidence: "candidate", LocationKind: "message", RedactedMatch: "redacted",
	}}, 0, secrets.RulesVersion()))
	server, calls := modelServer(t, alwaysEntries(t))
	m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true; c.AllowCandidateFindings = true })
	_, err := m.RunPass(ctx, PassOptions{})
	require.NoError(t, err)
	_, err = m.RunPass(ctx, PassOptions{SessionID: "recent"})
	require.NoError(t, err)
	for _, call := range calls.all() {
		assert.NotContains(t, requestText(t, call, "user"), "user: start")
	}
	var count int
	require.NoError(t, d.Update(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT count(*) FROM session_digests").Scan(&count)
	}))
	assert.Zero(t, count)
}

func TestSessionDigestRejectsDrift(t *testing.T) {
	ctx := t.Context()
	d := newTestArchive(t)
	digestSession(t, d, "drift", db.Message{Role: "assistant", Content: "Pending."})
	before, err := d.GetSessionFull(ctx, "drift")
	require.NoError(t, err)
	growSession(t, d, "drift", []db.Message{{Role: "assistant", Content: "Signed."}}, 4)
	err = d.StoreSessionDigest(ctx, before, 3, "model", "Pending.")
	require.ErrorIs(t, err, db.ErrExtractSessionDrifted)
	got, err := d.SessionDigest(ctx, "drift")
	require.NoError(t, err)
	assert.Nil(t, got)
}
