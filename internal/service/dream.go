package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/timeutil"
)

// ErrDreamDigestNotFound indicates an absent snapshot for the requested machine.
var ErrDreamDigestNotFound = errors.New("dream digest not found")

// DreamReader reads one machine's stored results from an archive or replica.
type DreamReader interface {
	DreamDigest(ctx context.Context, machine, date string) (dream.Digest, error)
}

// DreamService serves stored snapshots and their findings to archive consumers.
type DreamService interface {
	DreamReader
	DreamFindings(ctx context.Context, machine, date string) (DreamFindings, error)
}

// DreamFindings identifies the stored snapshot supplying a list of findings.
type DreamFindings struct {
	Machine   string          `json:"machine"`
	Date      string          `json:"date"`
	Truncated bool            `json:"truncated"`
	Findings  []dream.Finding `json:"findings"`
}

// SupportsDream reports that a service exposes stored dream reads.
func SupportsDream(svc SessionService) bool {
	capability, ok := svc.(interface{ SupportsDream() bool })
	return ok && capability.SupportsDream()
}

// ValidateDreamScope requires one exact machine and an optional local date.
func ValidateDreamScope(machine, date string) error {
	if machine == "" || strings.TrimSpace(machine) != machine || strings.Contains(machine, ",") {
		return fmt.Errorf("%w: provide one exact machine identity", dream.ErrInvalidInput)
	}
	if date != "" && !timeutil.IsValidDate(date) {
		return fmt.Errorf("%w: date must be YYYY-MM-DD", dream.ErrInvalidInput)
	}
	return nil
}

// ReadDreamDigest validates scope and translates a missing archive row.
func ReadDreamDigest(ctx context.Context, store DreamReader, machine, date string) (dream.Digest, error) {
	if err := ValidateDreamScope(machine, date); err != nil {
		return dream.Digest{}, err
	}
	digest, err := store.DreamDigest(ctx, machine, date)
	if errors.Is(err, sql.ErrNoRows) {
		return dream.Digest{}, ErrDreamDigestNotFound
	}
	return digest, err
}

// DreamFindingsFromDigest retains scope when projecting the findings list.
func DreamFindingsFromDigest(digest dream.Digest) DreamFindings {
	return DreamFindings{Machine: digest.Machine, Date: digest.Date, Truncated: digest.Truncated, Findings: digest.Findings}
}

func (b *directBackend) SupportsDream() bool {
	_, ok := b.db.(DreamReader)
	return ok
}

func (b *directBackend) DreamDigest(ctx context.Context, machine, date string) (dream.Digest, error) {
	reader, ok := b.db.(DreamReader)
	if !ok {
		return dream.Digest{}, errors.New("this archive does not store dream digests")
	}
	return ReadDreamDigest(ctx, reader, machine, date)
}

func (b *directBackend) DreamFindings(ctx context.Context, machine, date string) (DreamFindings, error) {
	digest, err := b.DreamDigest(ctx, machine, date)
	return DreamFindingsFromDigest(digest), err
}
