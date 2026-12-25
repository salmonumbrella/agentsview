package sync_test

import (
	"database/sql"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/sync"
)

// writeClaudeFormatPeerTranscript writes two peer messages and their replies in
// the transcript format Claude Code and its compatible agents share.
func writeClaudeFormatPeerTranscript(t *testing.T, path, sessionID string) {
	t.Helper()
	user := func(uuid string, parent any, body string) map[string]any {
		return map[string]any{
			"type": "user", "uuid": uuid, "parentUuid": parent, "sessionId": sessionID,
			"timestamp": "2026-09-22T10:00:00Z",
			"message":   map[string]any{"role": "user", "content": peerTask(body)},
		}
	}
	reply := func(uuid, parent string) map[string]any {
		return map[string]any{
			"type": "assistant", "uuid": uuid, "parentUuid": parent, "sessionId": sessionID,
			"timestamp": "2026-09-22T10:00:05Z",
			"message": map[string]any{
				"id": "msg_" + uuid, "role": "assistant", "model": usageOnlyModel,
				"content": []map[string]any{{"type": "text", "text": "Done."}},
				"usage":   map[string]any{"input_tokens": 10, "output_tokens": visibleOutputTokens},
			},
		}
	}
	writeJSONLFile(t, path,
		user("u1", nil, "Mend the kite tail"), reply("a1", "u1"),
		user("u2", "a1", "Tie the bridle"), reply("a2", "u2"),
	)
}

// Usage storage keeps no message subtype, so the upgrade counts peer messages by
// reparsing sources in place: sessions and pinned messages keep their identity.
func TestUsageOnlyUpgradeCountsPeerMessages(t *testing.T) {
	t.Parallel()
	const id = "11111111-1111-4111-8111-111111111111"
	cases := []struct {
		agent     parser.AgentType
		sessionID string
		write     func(t *testing.T, dir string)
	}{
		{parser.AgentClaude, id, func(t *testing.T, dir string) {
			t.Helper()
			writeClaudeFormatPeerTranscript(t, filepath.Join(dir, "proj", id+".jsonl"), id)
		}},
		{parser.AgentCowork, "cowork:" + id, func(t *testing.T, dir string) {
			t.Helper()
			_, path := writeCoworkSyncFixture(t, dir, coworkSyncFixture{sessionUUID: id, cliID: id, title: "Kites"})
			writeClaudeFormatPeerTranscript(t, path, id)
		}},
		{parser.AgentQoder, "qoder:" + id, func(t *testing.T, dir string) {
			t.Helper()
			writeClaudeFormatPeerTranscript(t, filepath.Join(dir, "-workspace-demo", id+".jsonl"), id)
		}},
		{parser.AgentIcodemate, "icodemate:" + id, func(t *testing.T, dir string) {
			t.Helper()
			writeClaudeFormatPeerTranscript(t, filepath.Join(dir, "proj", id+".jsonl"), id)
		}},
		{parser.AgentCodeBuddy, "codebuddy:run-1", func(t *testing.T, dir string) {
			t.Helper()
			user := func(msgID string, body string) map[string]any {
				return map[string]any{
					"id": msgID, "type": "message", "role": "user", "timestamp": 1793000000001,
					"sessionId": "run-1", "cwd": "/workspace/demo",
					"content": []map[string]any{{
						"type": "input_text",
						"text": `<teammate-message teammate_id="lead">` + "\n" + body + "\n</teammate-message>",
					}},
				}
			}
			reply := func(msgID, parent string) map[string]any {
				return map[string]any{
					"id": msgID, "parentId": parent, "type": "message", "role": "assistant",
					"timestamp": 1793000000002,
					"content":   []map[string]any{{"type": "output_text", "text": "Done."}},
					"providerData": map[string]any{
						"agent": "cli", "messageId": msgID, "stepSeq": 1, "model": usageOnlyModel,
						"rawUsage": map[string]any{"prompt_tokens": 10, "completion_tokens": visibleOutputTokens},
					},
				}
			}
			writeJSONLFile(t, filepath.Join(dir, "projects", "-workspace-demo", "run-1.jsonl"),
				user("u1", "Mend the kite tail"), reply("a1", "u1"),
				user("u2", "Tie the bridle"), reply("a2", "u2"),
			)
		}},
	}
	for _, tc := range cases {
		t.Run(string(tc.agent), func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dir := t.TempDir()
			tc.write(t, dir)
			archivePath := filepath.Join(t.TempDir(), "archive.db")
			open := func() *db.DB {
				d, err := db.OpenIsolatedWithArchiveContent(ctx, archivePath, config.ArchiveContentUsage)
				require.NoError(t, err)
				t.Cleanup(func() { _ = d.Close() })
				return d
			}
			cfg := sync.EngineConfig{
				AgentDirs: map[parser.AgentType][]string{tc.agent: {dir}},
				Machine:   "local", ArchiveContent: config.ArchiveContentUsage,
			}
			database := open()
			engine := sync.NewEngine(ctx, database, cfg)
			require.Zero(t, engine.SyncAll(ctx, nil).Failed)
			before := fetchMessages(t, database, tc.sessionID)
			require.NotEmpty(t, before)
			_, err := database.PinMessage(ctx, tc.sessionID, before[0].ID, new("saved reply"))
			require.NoError(t, err)
			engine.Close()
			require.NoError(t, database.Close())

			// Model data version 282, where nothing had counted peer messages.
			raw, err := sql.Open("sqlite3", archivePath)
			require.NoError(t, err)
			t.Cleanup(func() { _ = raw.Close() })
			_, err = raw.ExecContext(ctx, `
				UPDATE sessions SET peer_message_count = 0, data_version = 282;
				PRAGMA user_version = 282`)
			require.NoError(t, err)
			require.NoError(t, raw.Close())

			reopened := open()
			assert.False(t, reopened.NeedsResync(), "the archive upgrades in place")
			upgraded := sync.NewEngine(ctx, reopened, cfg)
			defer upgraded.Close()
			require.Zero(t, upgraded.SyncAll(ctx, nil).Failed)

			page, err := reopened.ListSessions(ctx, db.SessionFilter{ExcludeOneShot: true})
			require.NoError(t, err)
			require.Len(t, page.Sessions, 1)
			assert.Equal(t, tc.sessionID, page.Sessions[0].ID)
			assert.Equal(t, 2, page.Sessions[0].PeerMessageCount)
			pins, err := reopened.ListPinnedMessages(ctx, tc.sessionID, "")
			require.NoError(t, err)
			require.Len(t, pins, 1)
			assert.Equal(t, before[0].ID, pins[0].MessageID)
		})
	}
}
