package db

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFileDigestOccurrenceDowngradeInvalidatesBackfill(t *testing.T) {
	ctx := t.Context()
	d := testDB(t)
	insertSession(t, d, "example", "demo")
	content := `[{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII="}]`
	require.NoError(t, d.InsertMessages(ctx, []Message{{SessionID: "example", Role: "assistant", ToolCalls: []ToolCall{{ToolName: "Read", ResultContent: content}}}}))
	digest := RetainedToolResultImages(content)[0].SHA256
	require.NoError(t, d.BackfillImageTextOccurrences(ctx))
	page, err := d.FileReferencesByDigest(ctx, digest, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, page.Total)
	_, err = d.getWriter().ExecContext(ctx, `DELETE FROM image_text_occurrences; DELETE FROM stats WHERE key='image_text_occurrences_backfill_v2'`)
	require.NoError(t, err)
	ready, err := d.ImageTextOccurrencesReady(ctx)
	require.NoError(t, err)
	require.False(t, ready)
	require.NoError(t, d.BackfillImageTextOccurrences(ctx))
	page, err = d.FileReferencesByDigest(ctx, digest, 0, 10)
	require.NoError(t, err)
	require.Equal(t, 1, page.Total)
}

func TestFileDigestOccurrenceLegacyAndRepeatedIDs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		index any
	}{{"duplicate zero", 0}, {"null indexes", nil}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			d := testDB(t)
			insertSession(t, d, "example", "demo")
			first := `[{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII="}]`
			second := `[{"type":"input_image","image_url":"data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7"}]`
			require.NoError(t, d.InsertMessages(ctx, []Message{{SessionID: "example", Role: "assistant", ToolCalls: []ToolCall{
				{ToolName: "First", ToolUseID: "same", ResultContent: first},
				{ToolName: "Second", ToolUseID: "same", ResultEvents: []ToolResultEvent{{Source: "tool_result", Status: "completed", Content: second}}},
			}}}))
			require.NoError(t, d.BackfillImageTextOccurrences(ctx))
			_, err := d.getWriter().ExecContext(ctx, `UPDATE tool_calls SET call_index=? WHERE session_id='example'`, tc.index)
			require.NoError(t, err)
			// Old indexes can contain stale rows and lack the first call's result.
			_, err = d.getWriter().ExecContext(ctx, `UPDATE stats SET value=1 WHERE key=?`, imageTextBackfillKey)
			require.NoError(t, err)
			_, err = d.getWriter().ExecContext(ctx, `UPDATE image_text_occurrences SET image_hash='stale'`)
			require.NoError(t, err)
			ready, err := d.ImageTextOccurrencesReady(ctx)
			require.NoError(t, err)
			require.False(t, ready)
			require.NoError(t, d.BackfillImageTextOccurrences(ctx))
			ready, err = d.ImageTextOccurrencesReady(ctx)
			require.NoError(t, err)
			require.True(t, ready)
			for _, tc := range []struct {
				content, name string
				index         int
				event         *int
			}{{first, "First", 0, nil}, {second, "Second", 1, new(0)}} {
				page, err := d.FileReferencesByDigest(ctx, RetainedToolResultImages(tc.content)[0].SHA256, 0, 10)
				require.NoError(t, err)
				require.Equal(t, 1, page.Total)
				require.Len(t, page.Occurrences, 1)
				require.Equal(t, new(tc.name), page.Occurrences[0].ToolName)
				require.Equal(t, new(tc.index), page.Occurrences[0].CallIndex)
				require.Equal(t, tc.event, page.Occurrences[0].EventIndex)
			}
		})
	}
}
