package artifact

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
)

func TestIntervalSegmentVersionAndRoundTrip(t *testing.T) {
	for _, call := range []db.ToolCall{{StartedAt: "2026-01-01T00:00:00.123Z"}, {PairingUnresolved: true}} {
		data, err := encodeSegment([]db.Message{{Ordinal: 0, Role: "assistant", ToolCalls: []db.ToolCall{call}}})
		require.NoError(t, err)
		require.Contains(t, string(data), `"v":8`)
		msgs, err := decodeSegment(data)
		require.NoError(t, err)
		require.Len(t, msgs, 1)
		require.Len(t, msgs[0].ToolCalls, 1)
		require.Equal(t, call.StartedAt, msgs[0].ToolCalls[0].StartedAt)
		require.Equal(t, call.PairingUnresolved, msgs[0].ToolCalls[0].PairingUnresolved)
	}
	for _, version := range []string{"6", "7"} {
		msgs, err := decodeSegment([]byte(`{"v":` + version + `,"ordinal":0,"role":"assistant","tool_calls":[{"tool_name":"Bash"}]}`))
		require.NoError(t, err)
		require.Empty(t, msgs[0].ToolCalls[0].StartedAt)
		require.False(t, msgs[0].ToolCalls[0].PairingUnresolved)
	}
}

func TestIntervalSessionPushIdentity(t *testing.T) {
	m := segmentMessage{Ordinal: 0, Role: "assistant", ToolCalls: []segmentToolCall{{ToolName: "Bash", ToolUseID: "x"}}}
	before, err := canonicalJSON(sessionPushIdentity(m))
	require.NoError(t, err)
	require.NotContains(t, string(before), "started_at")
	require.NotContains(t, string(before), "pairing_unresolved")
	m.ToolCalls[0].StartedAt = "2026-01-01T00:00:00.123Z"
	after, err := canonicalJSON(sessionPushIdentity(m))
	require.NoError(t, err)
	require.NotEqual(t, string(before), string(after))
	m.ToolCalls[0].PairingUnresolved = true
	unresolved, err := canonicalJSON(sessionPushIdentity(m))
	require.NoError(t, err)
	require.NotEqual(t, string(after), string(unresolved))
}

func TestIntervalSegmentRejectsInvalidStart(t *testing.T) {
	for _, value := range []string{`"bad"`, `123`} {
		_, err := decodeSegment([]byte(`{"v":8,"ordinal":0,"role":"assistant","tool_calls":[{"tool_name":"Bash","started_at":` + value + `}]}`))
		require.Error(t, err)
	}
}

func TestIntervalSegmentRejectsInvalidPairingFlag(t *testing.T) {
	for _, value := range []string{`"true"`, `1`, `{}`} {
		_, err := decodeSegment([]byte(`{"v":8,"ordinal":0,"role":"assistant","tool_calls":[{"tool_name":"Bash","pairing_unresolved":` + value + `}]}`))
		require.Error(t, err)
	}
}

func TestTerminalSegmentRoundTrip(t *testing.T) {
	data, err := encodeSegment([]db.Message{{Ordinal: 0, Role: "assistant", ToolCalls: []db.ToolCall{{ToolName: "Bash", ResultEvents: []db.ToolResultEvent{{Source: "function_call_output", Terminal: true, ProcessID: "7"}}}}}})
	require.NoError(t, err)
	require.Contains(t, string(data), `"v":9`)
	msgs, err := decodeSegment(data)
	require.NoError(t, err)
	require.True(t, msgs[0].ToolCalls[0].ResultEvents[0].Terminal)
	require.Equal(t, "7", msgs[0].ToolCalls[0].ResultEvents[0].ProcessID)
	_, err = decodeSegment([]byte(`{"v":8,"ordinal":0,"role":"assistant","tool_calls":[{"tool_name":"Bash","result_events":[{"terminal":true}]}]}`))
	require.ErrorContains(t, err, "terminal evidence requires segment v9")
}

func TestExecutionEvidenceManifestRoundTrip(t *testing.T) {
	session := db.Session{ID: "evidence", ExecutionEvidenceJSON: `[{"kind":"gap","reason":"skipped_record"}]`}
	wire := manifestSessionFromDB(session)
	data, err := canonicalJSON(wire)
	require.NoError(t, err)
	var decoded manifestSession
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Equal(t, session.ExecutionEvidenceJSON, decoded.dbSession().ExecutionEvidenceJSON)
}

func TestExecutionEvidenceManifestRejectsDowngrade(t *testing.T) {
	for _, version := range []int{9, 10} {
		data, err := canonicalJSON(manifest{Version: version, Origin: "fixture", NativeSessionID: "evidence", Session: manifestSession{ID: "evidence", ExecutionEvidenceJSON: `[{"kind":"gap"}]`}})
		require.NoError(t, err)
		decoded, err := decodeManifestWithLimits(data, productionArtifactLimits())
		if version == 9 {
			require.ErrorContains(t, err, "execution evidence requires manifest v10")
		} else {
			require.NoError(t, err)
			require.NotEmpty(t, decoded.Session.ExecutionEvidenceJSON)
		}
	}
}

func TestExecutionEvidenceOnlySessionExport(t *testing.T) {
	database := testExportDB(t)
	store := newTestArtifactStore(t)
	require.NoError(t, database.UpsertSession(t.Context(), db.Session{ID: "evidence-only", Agent: "codex", Machine: "local", ExecutionEvidenceJSON: `[{"kind":"gap","reason":"skipped_record"}]`}))
	result, err := ExportToStore(t.Context(), database, store, ExportOptions{Origin: contractOrigin})
	require.NoError(t, err)
	require.Equal(t, 1, result.ExportedSessions)
	checkpoint := latestStoreCheckpointForTest(t, store, contractOrigin)
	ref, err := NewRef(contractOrigin, KindManifests, checkpoint.Sessions[contractOrigin+"~evidence-only"]+".json")
	require.NoError(t, err)
	data := readContractArtifact(t, store, ref)
	published, err := decodeManifestWithLimits(data, productionArtifactLimits())
	require.NoError(t, err)
	require.Equal(t, 10, published.Version)
	require.Zero(t, published.Session.MessageCount)
	require.Equal(t, `[{"kind":"gap","reason":"skipped_record"}]`, published.Session.ExecutionEvidenceJSON)
}
