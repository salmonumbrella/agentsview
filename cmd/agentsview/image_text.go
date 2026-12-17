package main

import (
	"context"
	"log"
	"time"

	"go.kenn.io/agentsview/internal/config"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/imagetext"
	"go.kenn.io/agentsview/internal/poller"
	"go.kenn.io/agentsview/internal/server"
	"go.kenn.io/docbank/document/glmocr"
)

func setupImageText(ctx context.Context, cfg config.Config, database *db.DB) (*imagetext.Manager, error) {
	if cfg.HostedRawMode() {
		return nil, nil
	}
	manager, err := setupDaemonImageText(cfg, database)
	if err != nil {
		return nil, err
	}
	if manager == nil {
		return nil, maintainImagesWithoutOCR(ctx, cfg, database)
	}
	return manager, nil
}

// maintainImagesWithoutOCR runs after HTTP readiness when no OCR job owns
// backfill. Docbank still needs the locations of retained tool-result images.
func maintainImagesWithoutOCR(ctx context.Context, cfg config.Config, database *db.DB) error {
	if !cfg.ImageOccurrencesEnabled() || database.ArchiveContent().OmitsToolContent() {
		return database.ClearImageText(ctx)
	}
	if err := database.ClearImageTextCache(ctx); err != nil {
		return err
	}
	return database.BackfillImageTextOccurrences(ctx)
}

// setupDaemonImageText configures image-text OCR without running synchronous
// database deletes before HTTP readiness. When image text is disabled or
// disallowed by archive content policy it returns nil; callers schedule
// maintainImagesWithoutOCR after HTTP listen.
func setupDaemonImageText(cfg config.Config, database *db.DB) (*imagetext.Manager, error) {
	if cfg.HostedRawMode() {
		return nil, nil
	}
	if !cfg.ImageText.Enabled || cfg.ArchiveContent.OmitsToolContent() || database.ArchiveContent().OmitsToolContent() {
		if cfg.ImageText.Enabled {
			log.Print("image_text: disabled because archive_content omits tool results; clearing image text")
		}
		return nil, nil
	}
	policy, err := cfg.ImageText.Policy()
	if err != nil {
		return nil, err
	}
	client, err := glmocr.NewClient(policy, glmocr.ClientConfig{})
	if err != nil {
		return nil, err
	}
	processor, err := imagetext.ProcessorKey(policy)
	if err != nil {
		return nil, err
	}
	return &imagetext.Manager{DB: database, Client: client, Processor: processor}, nil
}

func imageTextJob(manager *imagetext.Manager, idle *server.IdleTracker) poller.Job {
	return poller.Job{Name: "image-text", Interval: time.Minute, RunAtStart: true, Run: func(ctx context.Context) error {
		done, ok := idle.BeginWork()
		if !ok {
			return nil
		}
		defer done()
		return manager.Run(ctx)
	}}
}
