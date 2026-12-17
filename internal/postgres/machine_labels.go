package postgres

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"strings"
	"time"

	"go.kenn.io/agentsview/internal/db"
)

func (s *Store) GetMachineLabels(ctx context.Context) (map[string]string, error) {
	return s.getMachineMetadata(ctx, db.MachineLabelKeyPrefix)
}

func (s *Store) GetMachineAliases(ctx context.Context) (map[string]string, error) {
	return s.getMachineMetadata(ctx, db.MachineAliasKeyPrefix)
}

// GetMachineLastPushAt combines archives and targets by machine identity.
func (s *Store) GetMachineLastPushAt(ctx context.Context) (map[string]string, error) {
	rows, err := s.pg.QueryContext(ctx, `
		SELECT value FROM sync_metadata
		WHERE key LIKE $1 ESCAPE '\'`, machineMetadataPattern(pushMarkerLastPushAtKeyPrefix))
	if err != nil {
		return nil, fmt.Errorf("reading machine push times: %w", err)
	}
	defer rows.Close()
	latest := make(map[string]time.Time)
	for rows.Next() {
		var raw string
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var entry struct {
			Machine string    `json:"machine"`
			At      time.Time `json:"at"`
		}
		if json.Unmarshal([]byte(raw), &entry) != nil || entry.Machine == "" || entry.At.IsZero() {
			continue
		}
		if entry.At.After(latest[entry.Machine]) {
			latest[entry.Machine] = entry.At
		}
	}
	lastPushAt := make(map[string]string, len(latest))
	for machine, at := range latest {
		lastPushAt[machine] = FormatISO8601(at)
	}
	return lastPushAt, rows.Err()
}

func machineMetadataPattern(prefix string) string {
	return strings.ReplaceAll(prefix, "_", "\\_") + "%"
}

func (s *Store) getMachineMetadata(ctx context.Context, prefix string) (map[string]string, error) {
	rows, err := s.pg.QueryContext(ctx, `
		SELECT key, value FROM sync_metadata
		WHERE key LIKE $1 ESCAPE '\'`, machineMetadataPattern(prefix))
	if err != nil {
		return nil, fmt.Errorf("reading machine metadata: %w", err)
	}
	defer rows.Close()
	metadata := make(map[string]string)
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, err
		}
		metadata[strings.TrimPrefix(key, prefix)] = value
	}
	return metadata, rows.Err()
}

func (s *Sync) syncMachineMetadata(ctx context.Context) error {
	labels, err := s.local.GetMachineLabels(ctx)
	if err != nil {
		return err
	}
	aliases, err := s.local.GetMachineAliases(ctx)
	if err != nil {
		return err
	}
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("starting machine metadata sync: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	for prefix, values := range map[string]map[string]string{
		db.MachineLabelKeyPrefix: labels,
		db.MachineAliasKeyPrefix: aliases,
	} {
		for machine, value := range values {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO sync_metadata (key, value) VALUES ($1, $2)
				ON CONFLICT(key) DO UPDATE SET value = excluded.value
				WHERE sync_metadata.value IS DISTINCT FROM excluded.value`,
				prefix+machine, value); err != nil {
				return fmt.Errorf("syncing machine metadata: %w", err)
			}
		}
	}
	return tx.Commit()
}
