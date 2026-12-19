// Package dream selects durable archive evidence for one machine and local day.
package dream

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// MaxCandidates bounds provider calls per day. Stores return one extra row to signal truncation.
const MaxCandidates = 100

var (
	ErrDisabled     = errors.New("dream: disabled")
	ErrInvalidInput = errors.New("dream: invalid input")
)

// Candidate holds only scoped archive signals, never transcript messages.
type Candidate struct {
	ID        string `json:"id"`
	Kind      string `json:"kind"`
	SessionID string `json:"session_id"`
	Project   string `json:"project,omitempty"`
	Text      string `json:"text"`
	Ordinals  []int  `json:"ordinals,omitempty"`
}

type Thresholds struct {
	Durable       float64 `json:"durable"`
	Type          float64 `json:"type"`
	Contradiction float64 `json:"contradiction"`
}

// Finding uses nil probabilities for questions omitted or refused.
type Finding struct {
	Candidate         Candidate          `json:"candidate"`
	Durable           *float64           `json:"durable" nullable:"true"`
	Type              string             `json:"type,omitempty"`
	TypeProbability   *float64           `json:"type_probability,omitempty"`
	TypeProbabilities map[string]float64 `json:"type_probabilities,omitempty"`
	Contradiction     *float64           `json:"contradiction,omitempty"`
	ComparedID        string             `json:"compared_id,omitempty"`
	Decision          string             `json:"decision"`
	Reason            string             `json:"reason"`
}

type Digest struct {
	Machine    string     `json:"machine"`
	Date       string     `json:"date"`
	Timezone   string     `json:"timezone"`
	BuiltAt    time.Time  `json:"built_at"`
	Model      string     `json:"model"`
	Thresholds Thresholds `json:"thresholds"`
	Truncated  bool       `json:"truncated,omitempty"`
	Findings   []Finding  `json:"findings"`
}

// Store is the writable local archive. A missing digest returns sql.ErrNoRows.
// SaveDreamDigest leaves an existing snapshot unchanged.
type Store interface {
	Path() string
	DreamMachine(ctx context.Context, machine string) (string, error)
	DreamCandidates(ctx context.Context, machine string, start, end time.Time) ([]Candidate, error)
	DreamDigest(ctx context.Context, machine, date string) (Digest, error)
	SaveDreamDigest(ctx context.Context, digest Digest) error
	PreviousDreamDigest(ctx context.Context, machine, beforeDate string) (Digest, error)
}

type Options struct {
	Enabled    bool
	Machine    string
	APIKey     string `json:"-"`
	Types      []string
	Thresholds Thresholds
	Location   *time.Location
	Now        func() time.Time
	transport  http.RoundTripper
}
