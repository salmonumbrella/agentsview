package parser

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image/color"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/assets"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestClaudeProviderPeerUserMessages(t *testing.T) {
	// Synthetic records based on the Claude Code 2.1.310 artifact in #2718.
	const peerText = "Another Claude session sent a message:\n<cross-session-message from=\"uds:/tmp/peer.sock\" from-name=\"peer-a\" from-mode=\"prompting\">\nPING\n</cross-session-message>\n\nThis came from another Claude session."
	const humanText = "Explain <cross-session-message> in the documentation."
	const initial = "{\"type\":\"agent-setting\",\"entrypoint\":\"cli\"}\n"
	for _, blocks := range []bool{false, true} {
		for _, meta := range []bool{false, true} {
			t.Run(fmt.Sprintf("blocks=%t/meta=%t", blocks, meta), func(t *testing.T) {
				var content any = peerText
				if blocks {
					content = []map[string]string{{"type": "text", "text": peerText}}
				}
				encoded, err := json.Marshal(content)
				require.NoError(t, err)
				appended := fmt.Sprintf(`{"type":"user","uuid":"peer-1","isMeta":%t,"promptSource":"system","turnOrigin":"peer","origin":{"kind":"peer","name":"peer-a","body":"PING"},"message":{"role":"user","content":%s}}`, meta, encoded) + "\n" +
					`{"type":"user","uuid":"notice-1","parentUuid":"peer-1","isMeta":true,"promptSource":"system","message":{"content":"[Cross-session delivery notice]"}}` + "\n" +
					fmt.Sprintf(`{"type":"user","uuid":"human-1","parentUuid":"notice-1","message":{"content":%q}}`, humanText) + "\n" +
					`{"type":"assistant","uuid":"reply-1","parentUuid":"human-1","message":{"role":"assistant","content":"It wraps a peer message."}}` + "\n"
				root := t.TempDir()
				path := filepath.Join(root, "project", "peer.jsonl")
				writeSourceFile(t, path, initial+appended)
				provider, ok := NewProvider(AgentClaude, ProviderConfig{Roots: []string{root}, Machine: "local"})
				require.True(t, ok)
				source, found, err := provider.FindSource(t.Context(), FindSourceRequest{RawSessionID: "peer"})
				require.NoError(t, err)
				require.True(t, found)
				fingerprint := SourceFingerprint{Key: path, Size: int64(len(initial) + len(appended))}
				for _, incremental := range []bool{false, true} {
					t.Run(fmt.Sprintf("incremental=%t", incremental), func(t *testing.T) {
						var messages []ParsedMessage
						if incremental {
							out, status, err := provider.ParseIncremental(t.Context(), IncrementalRequest{
								Source: source, Fingerprint: fingerprint, SessionID: "peer",
								Offset: int64(len(initial)), StoredEntrypoint: "cli",
							})
							require.NoError(t, err)
							require.Equal(t, IncrementalApplied, status)
							assert.Equal(t, int64(len(appended)), out.ConsumedBytes)
							assert.Equal(t, 1, out.UserMessageCount)
							messages = out.Messages
						} else {
							out, err := provider.Parse(t.Context(), ParseRequest{Source: source, Fingerprint: fingerprint, Machine: "local"})
							require.NoError(t, err)
							require.Len(t, out.Results, 1)
							assert.Equal(t, humanText, out.Results[0].Result.Session.FirstMessage)
							assert.Equal(t, 1, out.Results[0].Result.Session.UserMessageCount)
							messages = out.Results[0].Result.Messages
						}
						require.Len(t, messages, 3)
						assert.Equal(t, peerText, messages[0].Content)
						assert.Equal(t, RoleUser, messages[0].Role)
						assert.True(t, messages[0].IsSystem)
						assert.Equal(t, "system", messages[0].SourceType)
						assert.Equal(t, "peer_message", messages[0].SourceSubtype)
						assert.Equal(t, "peer-1", messages[0].SourceUUID)
						assert.Equal(t, "system", messages[0].PromptSource)
						assert.Equal(t, humanText, messages[1].Content)
						assert.False(t, messages[1].IsSystem)
						assert.Equal(t, "It wraps a peer message.", messages[2].Content)
						for ordinal, message := range messages {
							assert.Equal(t, ordinal, message.Ordinal)
						}
					})
				}
			})
		}
	}
}

func TestClaudePeerRewindKeepsRetryIdentity(t *testing.T) {
	t.Parallel()
	var transcript strings.Builder
	transcript.WriteString("{\"type\":\"user\",\"uuid\":\"root\",\"message\":{\"content\":\"start\"}}\n")
	parent := "root"
	for i := range 4 {
		fmt.Fprintf(&transcript, `{"type":"user","uuid":"peer-%d","parentUuid":%q,"isMeta":true,"origin":{"kind":"peer"},"message":{"content":"Another Claude session sent a message: PING"}}`+"\n", i, parent)
		fmt.Fprintf(&transcript, `{"type":"assistant","uuid":"reply-%d","parentUuid":"peer-%d","message":{"content":"PONG"}}`+"\n", i, i)
		parent = fmt.Sprintf("reply-%d", i)
	}
	transcript.WriteString("{\"type\":\"user\",\"uuid\":\"retry\",\"parentUuid\":\"root\",\"message\":{\"content\":\"try again\"}}\n")
	path := createTestFile(t, "rewind.jsonl", transcript.String())
	results, err := parseClaudeSession(path, "project", "local")
	require.NoError(t, err)
	require.Len(t, results, 1, "peer messages must not create a human-turn fork")
	assert.Equal(t, "rewind", results[0].Session.ID)
	assert.Equal(t, 2, results[0].Session.UserMessageCount)
	require.Len(t, results[0].Messages, 2)
	assert.Equal(t, "try again", results[0].Messages[1].Content)
}

func TestClaudePeerRewindPreservesLegacyBranches(t *testing.T) {
	t.Parallel()
	content := loadFixture(t, "claude/peer_nonmeta_rewind.jsonl")
	pasted, err := json.Marshal("<pasted_content id=\"ab12\">\n<cross-session-message from=\"uds:/tmp/peer.sock\">\nPING\n</cross-session-message>\n</pasted_content id=\"ab12\">")
	require.NoError(t, err)
	// Without origin.kind, only the wrapper marks these as peer messages.
	for name, transcript := range map[string]string{
		"plain": content,
		"pasted": strings.NewReplacer(`"Another Claude session sent a message: PING"`, string(pasted),
			`,"origin":{"kind":"peer"}`, "").Replace(content),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assertClaudePeerRewindBranches(t, transcript)
		})
	}
}

func assertClaudePeerRewindBranches(t *testing.T, content string) {
	t.Helper()
	path := createTestFile(t, "rewind.jsonl", content)
	results, err := parseClaudeSession(path, "project", "local")
	require.NoError(t, err)
	require.Len(t, results, 2, "non-meta peer records must keep the original main branch and retry fork")
	assert.Equal(t, "rewind", results[0].Session.ID)
	assert.Equal(t, "start", results[0].Session.FirstMessage)
	assert.Equal(t, 1, results[0].Session.UserMessageCount)
	require.Len(t, results[0].Messages, 9)
	assert.Equal(t, "answer 3", results[0].Messages[8].Content)
	for _, ordinal := range []int{1, 3, 5, 7} {
		assert.True(t, results[0].Messages[ordinal].IsSystem)
		assert.Equal(t, "peer_message", results[0].Messages[ordinal].SourceSubtype)
	}
	assert.Equal(t, "rewind-retry", results[1].Session.ID)
	assert.Equal(t, "rewind", results[1].Session.ParentSessionID)
	assert.Equal(t, RelFork, results[1].Session.RelationshipType)
	assert.Equal(t, "try again", results[1].Session.FirstMessage)
	assert.Equal(t, 1, results[1].Session.UserMessageCount)
	require.Len(t, results[1].Messages, 2)
	assert.Equal(t, "retry answer", results[1].Messages[1].Content)
}

func TestClaudeProviderPastedContent(t *testing.T) {
	t.Parallel()
	// Wrapper grammar from static inspection of Claude Code 2.1.358.
	const open, end = "<pasted_content id=\"ab12\">\n", "\n</pasted_content id=\"ab12\">"
	const peerText = "<cross-session-message from=\"uds:/tmp/peer.sock\">\nPING\n</cross-session-message>"
	const quoted = "Explain this wrapper:\n" + open + "Please mend the kite" + end
	const initial = "{\"type\":\"agent-setting\",\"entrypoint\":\"cli\"}\n"
	const ide = "<ide_opened_file>main.go</ide_opened_file>\n"
	const twice = open + "one" + end + "\n" + open + "two" + end
	flat := func(text string) string { return strings.ReplaceAll(text, "\n", " ") }
	type pasteCase struct {
		name, prompt, title string
		peer, userOnly      bool
		image               bool
	}
	png := testjsonl.SolidPNGBase64(1, 1, color.RGBA{R: 200, A: 255})
	pngBody, err := base64.StdEncoding.DecodeString(png)
	require.NoError(t, err)
	pngRef, err := assets.Reference("image/png", pngBody)
	require.NoError(t, err)
	cases := []pasteCase{
		{name: "peer message", prompt: open + peerText + end, title: "Thanks", peer: true},
		{name: "peer message with image", prompt: open + peerText + end, title: "Thanks", peer: true, image: true},
		{name: "quoted tag", prompt: quoted, title: flat(quoted)},
		{name: "two pastes", prompt: twice, title: flat(twice)},
		// Only user entries split IDE context, and this peer stays a prompt there.
		{name: "peer after IDE context", prompt: ide + open + peerText + end, title: flat(peerText), userOnly: true},
	}
	// A pasted body is the user's text, whatever it looks like.
	for name, body := range map[string]string{
		"prompt":          "Please mend the kite",
		"continuation":    "This session is being continued. What does that mean?",
		"bash output":     "<bash-stdout>ok</bash-stdout>",
		"system reminder": "<system-reminder>quoted</system-reminder>\nWhat is this?",
		"IDE selection":   "<ide_selection>quoted</ide_selection>\nWhat is this?",
		"empty command":   "<command-name></command-name>",
	} {
		cases = append(cases, pasteCase{name: name, prompt: open + body + end, title: flat(body)})
	}
	for _, tt := range cases {
		encoded, err := json.Marshal(tt.prompt)
		require.NoError(t, err)
		if tt.image {
			encoded = fmt.Appendf(nil, `[{"type":"text","text":%s},{"type":"image","source":{"type":"base64","media_type":"image/png","data":"%s"}}]`, encoded, png)
		}
		lines := map[string]string{
			"user":           fmt.Sprintf(`{"type":"user","uuid":"first","timestamp":"2026-12-01T10:00:00Z","message":{"content":%s}}`, encoded),
			"queued_command": fmt.Sprintf(`{"type":"attachment","uuid":"first","timestamp":"2026-12-01T10:00:00Z","attachment":{"type":"queued_command","commandMode":"prompt","prompt":%s}}`, encoded),
		}
		if tt.userOnly {
			delete(lines, "queued_command")
		}
		for entry, line := range lines {
			t.Run(tt.name+"/"+entry, func(t *testing.T) {
				t.Parallel()
				appended := line + "\n" +
					`{"type":"assistant","uuid":"reply","parentUuid":"first","timestamp":"2026-12-01T10:00:01Z","message":{"content":"Done."}}` + "\n" +
					`{"type":"user","uuid":"thanks","parentUuid":"reply","timestamp":"2026-12-01T10:00:02Z","message":{"content":"Thanks"}}` + "\n"
				root := t.TempDir()
				path := filepath.Join(root, "project", "pasted.jsonl")
				writeSourceFile(t, path, initial+appended)
				provider, ok := NewProvider(AgentClaude, ProviderConfig{Roots: []string{root}, Machine: "local"})
				require.True(t, ok)
				source, found, err := provider.FindSource(t.Context(), FindSourceRequest{RawSessionID: "pasted"})
				require.NoError(t, err)
				require.True(t, found)
				fingerprint := SourceFingerprint{Key: path, Size: int64(len(initial) + len(appended))}
				userCount := 2
				if tt.peer {
					userCount = 1
				}
				assertMessages := func(t *testing.T, messages []ParsedMessage) {
					t.Helper()
					messages = slices.DeleteFunc(slices.Clone(messages), func(m ParsedMessage) bool {
						return m.SourceSubtype == "ide_opened_file"
					})
					require.Len(t, messages, 3)
					assert.Equal(t, RoleUser, messages[0].Role)
					want := strings.TrimPrefix(tt.prompt, ide)
					if tt.image {
						want = "![image](" + pngRef + ")\n\n" + want
						assert.Equal(t, []MessageImage{{Reference: pngRef, MediaType: "image/png", Body: pngBody}}, messages[0].Images)
					}
					assert.Equal(t, want, messages[0].Content)
					assert.Equal(t, tt.peer, messages[0].IsSystem)
					assert.Equal(t, tt.peer, messages[0].SourceSubtype == "peer_message")
				}

				full, err := provider.Parse(t.Context(), ParseRequest{Source: source, Fingerprint: fingerprint, Machine: "local"})
				require.NoError(t, err)
				require.Len(t, full.Results, 1)
				assert.Equal(t, tt.title, full.Results[0].Result.Session.FirstMessage)
				assert.Equal(t, userCount, full.Results[0].Result.Session.UserMessageCount)
				assertMessages(t, full.Results[0].Result.Messages)

				incremental, status, err := provider.ParseIncremental(t.Context(), IncrementalRequest{
					Source: source, Fingerprint: fingerprint, SessionID: "pasted",
					Offset: int64(len(initial)), StoredEntrypoint: "cli",
				})
				require.NoError(t, err)
				require.Equal(t, IncrementalApplied, status)
				assert.Equal(t, userCount, incremental.UserMessageCount)
				assertMessages(t, incremental.Messages)
			})
		}
	}
}
