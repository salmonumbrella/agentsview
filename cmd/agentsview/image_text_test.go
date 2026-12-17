package main

import (
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/docbank/document/glmocr"
	"go.kenn.io/docbank/document/ocr"
)

func TestImageTextRespectsArchiveContent(t *testing.T) {
	logs := captureLogOutput(t)
	ctx := t.Context()
	for _, tc := range []struct {
		name                           string
		configContent, databaseContent config.ArchiveContent
	}{
		{"config omits tool results", config.ArchiveContentTranscripts, config.ArchiveContentFull},
		{"archive omits tool results", config.ArchiveContentFull, config.ArchiveContentTranscripts},
		{"disabled", config.ArchiveContentFull, config.ArchiveContentFull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := db.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, d.Close()) })
			require.NoError(t, d.BackfillImageTextOccurrences(ctx))
			require.NoError(t, d.UpsertSession(ctx, db.Session{ID: "one", Project: "demo", Agent: "test"}))
			content := `[{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgppbWFnZQ=="}]`
			require.NoError(t, d.InsertMessages(ctx, []db.Message{{SessionID: "one", Role: "assistant", ToolCalls: []db.ToolCall{{ToolName: "Read", ResultContent: content}}}}))
			identity, err := ocr.NewIdentity("test", "model", "revision")
			require.NoError(t, err)
			require.NoError(t, d.SaveImageText(ctx, db.RetainedToolResultImages(content)[0].SHA256, identity, "invoice", false))
			d.SetArchiveContent(tc.databaseContent)
			cfg := config.Config{ArchiveContent: tc.configContent, ImageText: config.ImageTextConfig{Enabled: tc.name != "disabled"}}
			if tc.name != "disabled" {
				cfg.Integrations.Docbank = config.DocbankIntegration{URL: "https://example.com", APIKeyEnv: "DOCBANK_TEST_KEY"}
			}
			logs.Reset()
			manager, err := setupImageText(ctx, cfg, d)
			require.NoError(t, err)
			require.Nil(t, manager)
			if cfg.ImageText.Enabled {
				require.Contains(t, logs.String(), "image_text: disabled because archive_content omits tool results")
			} else {
				require.Empty(t, logs.String())
			}
			var count int
			require.NoError(t, d.Reader().QueryRow(ctx, `SELECT count(*) FROM image_text_cache`).Scan(&count))
			require.Zero(t, count)
			has, err := d.HasImageTextData(ctx)
			require.NoError(t, err)
			require.False(t, has)
		})
	}
}

func TestImageTextJobKeepsDaemonAwake(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d, err := db.Open(ctx, filepath.Join(t.TempDir(), "archive.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, d.Close()) })
	started, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-release
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"model":"glm-ocr","deployment_fingerprint":%q,"json_result":[[{"index":0,"label":"text","content":"known"}]]}`, glmocr.DefaultDeploymentFingerprint)
	}))
	t.Cleanup(srv.Close)
	body := base64.StdEncoding.EncodeToString([]byte("\x89PNG\r\n\x1a\nimage"))
	content := fmt.Sprintf(`[{"type":"input_image","image_url":"data:image/png;base64,%s"}]`, body)
	require.NoError(t, d.UpsertSession(ctx, db.Session{ID: "one", Project: "demo", Agent: "test", MessageCount: 1}))
	require.NoError(t, d.InsertMessages(ctx, []db.Message{{SessionID: "one", Role: "assistant", Content: "answer", ToolCalls: []db.ToolCall{{ToolName: "Read", ResultContent: content}}}}))
	manager, err := setupImageText(t.Context(), config.Config{ImageText: config.ImageTextConfig{Enabled: true, Endpoint: srv.URL + "/glmocr/parse"}}, d)
	require.NoError(t, err)
	idled := make(chan struct{})
	tracker := server.NewIdleTracker(time.Second, func() { close(idled) })
	finished := make(chan error, 1)
	go func() { finished <- imageTextJob(manager, tracker).Run(ctx) }()
	<-started
	trackerDone := make(chan struct{})
	go func() { tracker.Run(ctx); close(trackerDone) }()
	select {
	case <-idled:
		require.FailNow(t, "daemon idled during OCR")
	case <-time.After(2 * time.Second):
	}
	close(release)
	require.NoError(t, <-finished)
	policy, err := (config.ImageTextConfig{Enabled: true}).Policy()
	require.NoError(t, err)
	var processor string
	require.NoError(t, d.Reader().QueryRow(ctx, `SELECT processor FROM image_text_cache`).Scan(&processor))
	require.Equal(t, policy.Fingerprint(), processor)
	cancel()
	<-trackerDone
}

func TestDocbankMaintainsImagesWithoutOCR(t *testing.T) {
	ctx := t.Context()
	d := dbtest.OpenTestDB(t)
	const content = `[{"type":"input_image","image_url":"data:image/png;base64,YWJj"}]`
	const digest = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	insert := func(id string) {
		t.Helper()
		dbtest.SeedSession(t, d, id, "demo")
		require.NoError(t, d.InsertMessages(ctx, []db.Message{{SessionID: id, Role: "assistant", ToolCalls: []db.ToolCall{{ToolName: "Read", ResultContent: content}}}}))
	}
	insert("old")
	var cfg config.Config
	cfg.Integrations.Docbank = config.DocbankIntegration{URL: "https://example.com", APIKeyEnv: "DOCBANK_TEST_KEY"}
	manager, err := setupDaemonImageText(cfg, d)
	require.NoError(t, err)
	require.Nil(t, manager)
	has, err := d.HasImageTextData(ctx)
	require.NoError(t, err)
	require.False(t, has, "setup must defer the initial scan")
	require.NoError(t, maintainImagesWithoutOCR(ctx, cfg, d))
	sources, err := d.ImageTextSources(ctx, digest, 0, 10)
	require.NoError(t, err)
	require.Len(t, sources, 1)

	// Simulate a restart after disabling OCR, with Docbank still enabled.
	identity, err := ocr.NewIdentity("test", "model", "revision")
	require.NoError(t, err)
	require.NoError(t, d.SaveImageText(ctx, digest, identity, "invoice", false))
	require.NoError(t, maintainImagesWithoutOCR(ctx, cfg, d))
	rows, err := d.SessionImageTextRows(ctx, "old")
	require.NoError(t, err)
	require.Empty(t, rows)
	insert("new")
	sources, err = d.ImageTextSources(ctx, digest, 0, 10)
	require.NoError(t, err)
	require.Len(t, sources, 2)
	require.NoError(t, maintainImagesWithoutOCR(ctx, config.Config{}, d))
	has, err = d.HasImageTextData(ctx)
	require.NoError(t, err)
	require.False(t, has)
}
