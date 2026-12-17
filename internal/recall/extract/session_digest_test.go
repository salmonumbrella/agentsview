package extract

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"net/http"
	"strings"
	"sync/atomic"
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

func TestSessionDigestSessionRejectionDoesNotStopExtraction(t *testing.T) {
	ctx := t.Context()
	d := newTestArchive(t)
	digestSession(t, d, "rejected", db.Message{Role: "assistant", Content: "Rejected transcript."})
	digestSession(t, d, "next", db.Message{Role: "assistant", Content: "Another transcript."})
	server, calls := modelServer(t, func(text string, _ int) (int, string) {
		if strings.Contains(text, "user: Build") {
			if strings.Contains(text, "Rejected transcript") {
				return http.StatusBadRequest, `{"error":{"message":"invalid transcript"}}`
			}
			return http.StatusOK, completionBody(t, `{"body":"Another transcript."}`)
		}
		return http.StatusOK, completionBody(t, entriesJSON(t))
	})
	m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true })
	_, err := m.RunPass(ctx, PassOptions{})
	require.NoError(t, err)
	for _, id := range []string{"rejected", "next"} {
		got, err := d.SessionDigest(ctx, id)
		require.NoError(t, err)
		if id == "rejected" {
			assert.Nil(t, got, "a rejected request must not store a fallback digest")
		} else {
			require.NotNil(t, got, id)
		}
	}
	assert.Contains(t, m.digestRetries.failed, "rejected", "the rejected digest should be queued for retry")
	var extractedRejected, extractedNext bool
	for _, call := range calls.all() {
		text := requestText(t, call, "user")
		if !strings.Contains(text, "user: Build") {
			extractedRejected = extractedRejected || strings.Contains(text, "Rejected transcript")
			extractedNext = extractedNext || strings.Contains(text, "Another transcript")
		}
	}
	assert.True(t, extractedRejected, "rejected session should still be extracted")
	assert.True(t, extractedNext, "other session should still be extracted")
}

func TestSessionDigestIncompleteResponseContinuesExtraction(t *testing.T) {
	for _, reason := range []string{"length", "content_filter"} {
		t.Run(reason, func(t *testing.T) {
			d := newTestArchive(t)
			digestSession(t, d, "incomplete", db.Message{Role: "assistant", Content: "Finished."})
			server, calls := modelServer(t, func(text string, _ int) (int, string) {
				if strings.Contains(text, "user: Build") {
					return http.StatusOK, `{"choices":[{"finish_reason":"` + reason + `","message":{"content":"partial"}}]}`
				}
				return http.StatusOK, completionBody(t, entriesJSON(t, "release"))
			})
			m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true })
			_, err := m.RunPass(t.Context(), PassOptions{})
			require.NoError(t, err)
			got, err := d.SessionDigest(t.Context(), "incomplete")
			require.NoError(t, err)
			assert.Nil(t, got)
			assert.Contains(t, m.digestRetries.failed, "incomplete")
			var extracted bool
			for _, call := range calls.all() {
				text := requestText(t, call, "user")
				extracted = extracted || (!strings.Contains(text, "user: Build") && strings.Contains(text, "Finished."))
			}
			assert.True(t, extracted, "entry extraction should continue")
		})
	}
}

func TestSessionDigestTransientContinuesExtraction(t *testing.T) {
	d := newTestArchive(t)
	digestSession(t, d, "transient", db.Message{Role: "assistant", Content: "Finished."})
	updateSessionWrite(t, d, "-2 hours")
	var recovered atomic.Bool
	server, calls := modelServer(t, func(text string, _ int) (int, string) {
		if strings.Contains(text, "user: Build") {
			if recovered.Load() {
				return http.StatusOK, completionBody(t, `{"body":"Finished the release."}`)
			}
			return http.StatusServiceUnavailable, `{"error":"unavailable"}`
		}
		return http.StatusOK, completionBody(t, entriesJSON(t, "release"))
	})
	m := newManager(t, d, server.URL, func(c *ManagerConfig) {
		c.SessionDigests = true
		c.FailureBackoff = time.Nanosecond
	})
	_, err := m.RunPass(t.Context(), PassOptions{})
	require.NoError(t, err)
	got, err := d.SessionDigest(t.Context(), "transient")
	require.NoError(t, err)
	assert.Nil(t, got)
	var extracted bool
	for _, call := range calls.all() {
		text := requestText(t, call, "user")
		extracted = extracted || (!strings.Contains(text, "user: Build") && strings.Contains(text, "Finished."))
	}
	assert.True(t, extracted)
	entries, err := d.ListRecallEntries(t.Context(), db.RecallQuery{Limit: 50})
	require.NoError(t, err)
	require.NotEmpty(t, entries)

	recovered.Store(true)
	_, err = m.RunPass(t.Context(), PassOptions{})
	require.NoError(t, err)
	got, err = d.SessionDigest(t.Context(), "transient")
	require.NoError(t, err)
	if assert.NotNil(t, got, "the unchanged session's digest should be retried") {
		assert.Equal(t, "model", got.Source)
		assert.Equal(t, "Finished the release.", got.Body)
	}
	after, err := d.ListRecallEntries(t.Context(), db.RecallQuery{Limit: 50})
	require.NoError(t, err)
	assert.Equal(t, entries, after, "retrying the digest must not repeat extraction entries")
}

func TestSessionDigestEndpointRejection(t *testing.T) {
	d := newTestArchive(t)
	digestSession(t, d, "denied", db.Message{Role: "assistant", Content: "Finished."})
	server, calls := modelServer(t, func(string, int) (int, string) {
		return http.StatusForbidden, `{"error":"forbidden"}`
	})
	m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.SessionDigests = true })
	_, err := m.RunPass(t.Context(), PassOptions{})
	require.Error(t, err)
	assert.True(t, endpointScopedRejection(err))
	assert.Len(t, calls.all(), 1)
}

func TestSessionDigestCancellation(t *testing.T) {
	d := newTestArchive(t)
	server, _ := modelServer(t, alwaysEntries(t))
	m := newManager(t, d, server.URL, nil)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _, _, err := m.modelDigest(ctx, []Message{{Role: "user", Content: "Build it."}})
	require.ErrorIs(t, err, context.Canceled)
}

func TestSessionDigestOverBudgetFallsBack(t *testing.T) {
	d := newTestArchive(t)
	server, calls := modelServer(t, alwaysEntries(t))
	m := newManager(t, d, server.URL, func(c *ManagerConfig) { c.Segmenter.MaxWindowChars = 100 })
	source, body, through, err := m.modelDigest(t.Context(), []Message{
		{Ordinal: 2, Role: "system", Content: "ignored", IsSystem: true},
		{Ordinal: 3, Role: "user", Content: "Start."},
		{Ordinal: 4, Role: "assistant", Content: strings.Repeat("middle ", 30)},
		{Ordinal: 5, Role: "assistant", Content: "Finish."},
	})
	require.NoError(t, err)
	assert.Equal(t, "fallback", source)
	assert.Equal(t, "Start.\nFinish.", body)
	assert.Equal(t, 3, through, "a fallback covers only through the first visible user message")
	assert.Empty(t, calls.all())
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
			assert.Zero(t, next.CoversThroughOrdinal, "a fallback covers only the first user message")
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
