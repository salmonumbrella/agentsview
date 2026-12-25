package parser

import (
	"fmt"
	"image/color"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/testjsonl"
)

func TestIsHerdrPeerMessage(t *testing.T) {
	t.Parallel()
	const launch = `<hc from="t3 lead" reach="hc send t3 when done or stuck">Review x.rs</hc>`
	for _, tc := range []struct {
		name, content string
		want          bool
	}{
		{"report", `<hc from="t7 review">Two bugs in x.rs</hc>`, true},
		{"launch with reach", launch, true},
		{"another machine", `<hc from="buildbox/t7">done</hc>`, true},
		{"multiline text holding the closing tag", "<hc from=\"t7\">Ends with </hc>\nand goes on.</hc>", true},
		{"surrounding whitespace", "\n<hc from=\"t7\">done</hc>\n", true},
		{"tag quoted in a prompt", `What does <hc from="t7">done</hc> mean?`, false},
		{"tag followed by a prompt", `<hc from="t7">done</hc> explain this`, false},
		{"incomplete envelope", `<hc from="t7">done`, false},
		{"hc status note", `<hc>t1 reviewer is blocked (permission). See: hc read t1</hc>`, false},
		{"unknown attribute", `<hc from="t7" to="t1">done</hc>`, false},
		{"unknown reach text", `<hc from="t7" reach="call me">done</hc>`, false},
	} {
		assert.Equal(t, tc.want, isHerdrPeerMessage(tc.content), tc.name)
	}

	text, ok := HerdrPeerText("\n<hc from=\"t7\"> Ends with </hc>\nand goes on. </hc>\n")
	assert.True(t, ok)
	assert.Equal(t, " Ends with </hc>\nand goes on. ", text)
	// No hc send wrote a launch task.
	_, ok = HerdrPeerText(launch)
	assert.False(t, ok)
}

func TestClaudeHerdrPeerMessageRows(t *testing.T) {
	t.Parallel()
	const peer = `<hc from="t7 review">done</hc>`
	const crossSession = `<cross-session-message from="uds:/tmp/peer.sock">done</cross-session-message>`
	png := testjsonl.SolidPNGBase64(2, 2, color.RGBA{B: 200, A: 255})
	blocks := func(text string) string {
		return fmt.Sprintf(`[{"type":"text","text":%q},{"type":"image","source":{"type":"base64","media_type":"image/png","data":%q}}]`, text, png)
	}
	initial := testjsonl.JoinJSONL(testjsonl.ClaudeUserJSON("Please run the tests", tsEarly))
	content := initial + testjsonl.JoinJSONL(
		`{"type":"user","timestamp":"`+tsEarlyS1+`","message":{"content":`+blocks(peer)+`}}`,
		`{"type":"attachment","timestamp":"`+tsEarlyS5+`","attachment":{"type":"queued_command","prompt":`+blocks(peer)+`}}`,
		`{"type":"user","timestamp":"`+tsLate+`","message":{"content":`+blocks(crossSession)+`}}`,
	)

	full := parseTestContent(t, "herdr.jsonl", content, 1)[0]
	assert.Equal(t, 1, full.Session.UserMessageCount)
	require.Len(t, full.Messages, 4)
	appended, _, _, err := callParseClaudeSessionFrom(createTestFile(t, "herdr-inc.jsonl", content), int64(len(initial)), 1, "")
	require.NoError(t, err)
	require.Len(t, appended, 3)

	for _, messages := range [][]ParsedMessage{full.Messages[1:], appended} {
		for _, msg := range messages {
			assert.True(t, msg.IsSystem)
			assert.Equal(t, "peer_message", msg.SourceSubtype)
		}
		for _, msg := range messages[:2] {
			require.Len(t, msg.Images, 1)
			assert.Equal(t, "![image]("+msg.Images[0].Reference+")\n\n"+peer, msg.Content)
			assert.Equal(t, len(msg.Content), msg.ContentLength)
		}
		// The upgrade reparses only herdr transcripts, so other rows stay as stored.
		assert.Equal(t, crossSession, messages[2].Content)
		assert.Empty(t, messages[2].Images)
	}
}

func TestCodexHerdrPeerMessageOwnsItsSkillExpansion(t *testing.T) {
	t.Parallel()
	content := testjsonl.JoinJSONL(
		testjsonl.CodexSessionMetaJSON("herdr-skill", "/work", "user", tsEarly),
		testjsonl.CodexMsgJSON("user", "Please run the tests", tsEarlyS1),
		testjsonl.CodexMsgJSON("user", `<hc from="t7">Use $review</hc>`, tsEarlyS1),
		testjsonl.CodexMsgJSON("user", "<skill>\n<name>review</name>\n<path>/skills/review/SKILL.md</path>\nInstructions</skill>", tsEarlyS1),
	)
	session, messages := runCodexParserTest(t, "", content, false)
	assert.Equal(t, 1, session.UserMessageCount)
	require.Len(t, messages, 2)
	assert.Empty(t, messages[0].DirectSkills)
	assert.Equal(t, []SkillInvocation{{SkillName: "review"}}, messages[1].DirectSkills)
}

func TestPiHerdrPeerMessageKeepsEntryLinks(t *testing.T) {
	t.Parallel()
	_, messages := runPiParserTest(t, testjsonl.JoinJSONL(
		`{"type":"session","version":3,"id":"herdr","timestamp":"2026-12-02T10:00:00Z","cwd":"/work"}`,
		`{"type":"message","id":"u1","timestamp":"2026-12-02T10:00:01Z","message":{"role":"user","content":"Please run the tests"}}`,
		`{"type":"message","id":"u2","parentId":"u1","timestamp":"2026-12-02T10:00:02Z","message":{"role":"user","content":"<hc from=\"t7\">done</hc>"}}`,
		`{"type":"message","id":"u3","parentId":"u2","timestamp":"2026-12-02T10:00:03Z","message":{"role":"user","content":"Thanks"}}`,
	))
	require.Len(t, messages, 3)
	assert.True(t, messages[1].IsSystem)
	assert.Equal(t, "peer_message", messages[1].SourceSubtype)
	assert.Equal(t, messages[0].SourceUUID, messages[1].SourceParentUUID)
	assert.Equal(t, messages[1].SourceUUID, messages[2].SourceParentUUID)
	assert.NotEmpty(t, messages[1].SourceUUID)
}
