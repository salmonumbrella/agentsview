package dream

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/gofrs/flock"
	"go.kenn.io/agentsview/internal/timeutil"
	"go.kenn.io/kit/atomicfile"
)

// Validate checks operator settings without requiring a key for stored reads.
func (o Options) Validate() error {
	if o.Enabled && (strings.TrimSpace(o.Machine) == "" || strings.Contains(o.Machine, ",")) {
		return fmt.Errorf("%w: one machine is required", ErrInvalidInput)
	}
	if o.Location == nil {
		return fmt.Errorf("%w: timezone must be an IANA zone", ErrInvalidInput)
	}
	if !probability(o.Thresholds.Durable) || !probability(o.Thresholds.Type) || !probability(o.Thresholds.Contradiction) {
		return fmt.Errorf("%w: thresholds must be between 0 and 1", ErrInvalidInput)
	}
	if n := len(o.Types); n == 1 || n > 255 {
		return fmt.Errorf("%w: supply 2 to 255 types or omit the list", ErrInvalidInput)
	}
	seen := make(map[string]bool, len(o.Types))
	for _, value := range o.Types {
		if strings.TrimSpace(value) == "" || seen[value] {
			return fmt.Errorf("%w: types must be distinct and nonempty", ErrInvalidInput)
		}
		seen[value] = true
	}
	return nil
}

func (o Options) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

// Keep calendar arithmetic in UTC until converting the two local boundaries.
func (o Options) today() time.Time {
	y, m, d := o.now().In(o.Location).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func (o Options) machine(ctx context.Context, store Store, requested string) (string, error) {
	if !o.Enabled {
		return "", ErrDisabled
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := o.Validate(); err != nil {
		return "", err
	}
	if strings.TrimSpace(requested) == "" {
		return "", fmt.Errorf("%w: machine is required", ErrInvalidInput)
	}
	scope, err := store.DreamMachine(ctx, o.Machine)
	if err != nil {
		return "", err
	}
	if requested != o.Machine {
		machine, err := store.DreamMachine(ctx, requested)
		if err != nil {
			return "", err
		}
		if machine != scope {
			return "", fmt.Errorf("%w: machine is outside the configured scope", ErrInvalidInput)
		}
	}
	if scope == "" {
		return "", fmt.Errorf("%w: unresolved machine", ErrInvalidInput)
	}
	return scope, nil
}

// Run builds a complete local day, defaulting to yesterday.
func Run(ctx context.Context, store Store, opts Options, machine, date string) (result Digest, err error) {
	scope, err := opts.machine(ctx, store, machine)
	if err != nil {
		return Digest{}, err
	}
	today := opts.today()
	day := today.AddDate(0, 0, -1)
	if date != "" {
		day, err = time.Parse(time.DateOnly, date)
		if err != nil || !day.Before(today) {
			return Digest{}, fmt.Errorf("%w: date must be a complete local day (YYYY-MM-DD)", ErrInvalidInput)
		}
	}
	archive, err := lockArchive(ctx, store, scope)
	if err != nil {
		return Digest{}, err
	}
	defer func() { err = errors.Join(err, archive.lock.Unlock()) }()
	return archive.runDay(ctx, store, opts, scope, day)
}

// A failed first attempt has no earlier digest to anchor catch-up. Keep
// only its date so retry fetches fresh candidates, even after a restart.
type lockedArchive struct {
	lock        *flock.Flock
	pendingPath string
	pending     string
}

// Serialize the read, scoring and save across processes without holding
// a SQLite transaction over HTTP. The archive may be opened via a symlink.
func lockArchive(ctx context.Context, store Store, machine string) (*lockedArchive, error) {
	path, err := filepath.EvalSymlinks(store.Path())
	if err != nil {
		return nil, fmt.Errorf("dream: resolving archive path: %w", err)
	}
	lock := flock.New(path + ".dream.lock")
	locked, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("dream: locking archive: %w", err)
	}
	if !locked {
		return nil, errors.New("dream: archive lock unavailable")
	}
	marker := fmt.Sprintf("%s.dream.%x.pending", path, sha256.Sum256([]byte(machine)))
	data, err := os.ReadFile(marker)
	if errors.Is(err, os.ErrNotExist) {
		return &lockedArchive{lock: lock, pendingPath: marker}, nil
	}
	if err != nil {
		return nil, errors.Join(err, lock.Unlock())
	}
	if !timeutil.IsValidDate(string(data)) {
		return nil, errors.Join(errors.New("dream: invalid pending date"), lock.Unlock())
	}
	return &lockedArchive{lock: lock, pendingPath: marker, pending: string(data)}, nil
}

func (a *lockedArchive) clearPending(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Remove(a.pendingPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	a.pending = ""
	return nil
}

func (a *lockedArchive) runDay(ctx context.Context, store Store, opts Options, machine string, day time.Time) (Digest, error) {
	date := day.Format(time.DateOnly)
	existing, err := store.DreamDigest(ctx, machine, date)
	if err == nil {
		if a.pending == date {
			err = a.clearPending(ctx)
		}
		return existing, err
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return Digest{}, err
	}
	if a.pending == "" || date < a.pending {
		if err := atomicfile.WriteFile(a.pendingPath, []byte(date), atomicfile.WithPrivate()); err != nil {
			return Digest{}, fmt.Errorf("dream: saving pending date: %w", err)
		}
		a.pending = date
	}
	start := timeutil.DateStart(day, opts.Location)
	end := timeutil.DateStart(day.AddDate(0, 0, 1), opts.Location)
	candidates, err := store.DreamCandidates(ctx, machine, start, end)
	if err != nil {
		return Digest{}, err
	}
	d := Digest{
		Machine: machine, Date: date, Timezone: opts.Location.String(),
		Model: model, Thresholds: opts.Thresholds, Findings: []Finding{},
	}
	if len(candidates) > MaxCandidates {
		candidates = candidates[:MaxCandidates]
		d.Truncated = true
	}
	if len(candidates) > 0 {
		if strings.TrimSpace(opts.APIKey) == "" {
			return Digest{}, errors.New("dream: OpenAI API key missing from configured api_key_env")
		}
		prior, err := history(ctx, store, machine, date)
		if err != nil {
			return Digest{}, err
		}
		for _, candidate := range candidates {
			finding, err := opts.decide(ctx, candidate, comparison(candidate, prior))
			if err != nil {
				return Digest{}, err
			}
			d.Findings = append(d.Findings, finding)
		}
	}
	if err := ctx.Err(); err != nil {
		return Digest{}, err
	}
	d.BuiltAt = opts.now().UTC()
	if err := store.SaveDreamDigest(ctx, d); err != nil {
		return Digest{}, err
	}
	if a.pending == date {
		if err := a.clearPending(ctx); err != nil {
			return Digest{}, err
		}
	}
	return store.DreamDigest(ctx, machine, date)
}

const backfillDays = 7

// CatchUp starts with yesterday on a fresh archive. A later manual run
// must not hide missing days between two saved snapshots.
func CatchUp(ctx context.Context, store Store, opts Options) (err error) {
	if !opts.Enabled {
		return nil
	}
	scope, err := opts.machine(ctx, store, opts.Machine)
	if err != nil {
		return err
	}
	archive, err := lockArchive(ctx, store, scope)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, archive.lock.Unlock()) }()
	today := opts.today()
	first := today.AddDate(0, 0, -backfillDays)
	_, err = store.PreviousDreamDigest(ctx, scope, first.Format(time.DateOnly))
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	started := err == nil
	if archive.pending != "" && archive.pending < first.Format(time.DateOnly) {
		started = true
		if err := archive.clearPending(ctx); err != nil {
			return err
		}
	}
	for day := first; day.Before(today); day = day.AddDate(0, 0, 1) {
		if err := ctx.Err(); err != nil {
			return err
		}
		date := day.Format(time.DateOnly)
		if !started && date != archive.pending && day.AddDate(0, 0, 1).Before(today) {
			_, err := store.DreamDigest(ctx, scope, date)
			if err == nil {
				started = true
				continue
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			continue
		}
		started = true
		if _, err := archive.runDay(ctx, store, opts, scope, day); err != nil {
			return err
		}
	}
	return nil
}

// Bound history even when a machine has had a long idle spell.
func history(ctx context.Context, store Store, machine, date string) ([]Candidate, error) {
	var candidates []Candidate
	for range backfillDays {
		d, err := store.PreviousDreamDigest(ctx, machine, date)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return nil, err
		}
		if d.Machine != machine || d.Date >= date {
			return nil, errors.New("dream: invalid prior digest scope")
		}
		for _, f := range d.Findings {
			if f.Decision == "promoted" {
				candidates = append(candidates, f.Candidate)
			}
		}
		date = d.Date
	}
	return candidates, nil
}

func comparison(current Candidate, prior []Candidate) *Candidate {
	var best *Candidate
	for i, c := range prior {
		if c.SessionID != "" && c.SessionID == current.SessionID {
			return &prior[i]
		}
		if best == nil && c.Project != "" && c.Project == current.Project {
			best = &prior[i]
		}
	}
	return best
}
