package dream

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type testStore struct {
	mu           sync.Mutex
	path         string
	days         map[string]Digest
	current      []Candidate
	starts, ends []time.Time
	writes       []string
}

func newStore(t *testing.T) *testStore {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fixture.db")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	return &testStore{path: path, days: map[string]Digest{}}
}

func (s *testStore) Path() string { return s.path }

func (s *testStore) DreamMachine(_ context.Context, machine string) (string, error) {
	if machine == "local" {
		return "alpha", nil
	}
	return machine, nil
}

func (s *testStore) DreamDigest(_ context.Context, machine, date string) (Digest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.days[date]
	if !ok || d.Machine != machine {
		return Digest{}, sql.ErrNoRows
	}
	return d, nil
}

func (s *testStore) PreviousDreamDigest(_ context.Context, machine, before string) (Digest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var prior Digest
	for day, d := range s.days {
		if d.Machine == machine && day < before && day > prior.Date {
			prior = d
		}
	}
	if prior.Date == "" {
		return Digest{}, sql.ErrNoRows
	}
	return prior, nil
}

func (s *testStore) SaveDreamDigest(_ context.Context, d Digest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.days[d.Date] = d
	s.writes = append(s.writes, d.Date)
	return nil
}

func (s *testStore) DreamCandidates(_ context.Context, machine string, start, end time.Time) ([]Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if machine != "alpha" {
		return nil, sql.ErrNoRows
	}
	s.starts = append(s.starts, start)
	s.ends = append(s.ends, end)
	return s.current, nil
}

type testTransport struct {
	t         *testing.T
	dest      *url.URL
	transport http.RoundTripper
}

func (r testTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	assert.Equal(r.t, "https://api.openai.com/v1/decisions", req.URL.String())
	req = req.Clone(req.Context())
	req.URL.Scheme, req.URL.Host = r.dest.Scheme, r.dest.Host
	return r.transport.RoundTrip(req)
}

func options(t *testing.T, handler http.HandlerFunc) Options {
	t.Helper()
	loc, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	opts := Options{
		Enabled: true, Machine: "alpha", APIKey: "fixture-key", Location: loc,
		Thresholds: Thresholds{Durable: 0.8, Type: 0.7, Contradiction: 0.6},
		Now:        func() time.Time { return time.Date(2026, 3, 9, 12, 0, 0, 0, time.UTC) },
	}
	if handler == nil {
		handler = func(w http.ResponseWriter, _ *http.Request) {
			assert.Fail(t, "unexpected network call")
			w.WriteHeader(http.StatusForbidden)
		}
	}
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	dest, err := url.Parse(srv.URL)
	require.NoError(t, err)
	opts.transport = testTransport{t, dest, srv.Client().Transport}
	return opts
}

const (
	durableAnswer   = `{"name":"durable","type":"predicate","probability":0.8}`
	durableResponse = `{"model":"gpt-6-luna","answers":[` + durableAnswer + `]}`
	choiceAnswer    = `{"name":"type","type":"choice","choice":"fact","confidence":0.7,"probabilities":[{"value":"fact","probability":0.7},{"value":"procedure","probability":0.3}]}`
)

func TestDreamDecisions(t *testing.T) {
	for _, tc := range []struct{ name, durable, choice, conflict, decision string }{
		{"at cutoffs", "0.8", "0.7", "0.6", "review"},
		{"below contradiction", "0.8", "0.7", "0.59", "promoted"},
		{"weak durable", "0.79", "0.7", "0.3", "skipped"},
		{"weak type", "0.8", "0.69", "0.3", "skipped"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			s.current = []Candidate{{ID: "a", Project: "demo", Text: "keep rows"}}
			s.days["2026-03-07"] = Digest{Machine: "alpha", Date: "2026-03-07"}
			s.days["2026-03-06"] = Digest{Machine: "alpha", Date: "2026-03-06", Findings: []Finding{
				{Candidate: Candidate{ID: "x", Text: "different project"}, Decision: "promoted"},
				{Candidate: Candidate{ID: "p", Project: "demo", Text: "delete rows"}, Decision: "promoted"},
			}}
			s.days["2026-03-05"] = Digest{Machine: "beta", Date: "2026-03-05", Findings: []Finding{{Candidate: Candidate{ID: "b", Text: "private"}, Decision: "promoted"}}}
			opts := options(t, func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "Bearer fixture-key", r.Header.Get("Authorization"))
				assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
				var body struct {
					Model     string `json:"model"`
					Input     string `json:"input"`
					Questions []struct {
						Name    string `json:"name"`
						Choices []struct {
							Value string `json:"value"`
						} `json:"choices"`
					} `json:"questions"`
				}
				assert.NoError(t, json.UnmarshalRead(r.Body, &body))
				assert.Equal(t, "gpt-6-luna", body.Model)
				assert.Contains(t, body.Input, "keep rows")
				assert.Contains(t, body.Input, "delete rows")
				assert.NotContains(t, body.Input, "private")
				assert.NotContains(t, body.Input, "different project")
				if assert.Len(t, body.Questions, 3) {
					assert.Equal(t, "durable", body.Questions[0].Name)
					assert.Equal(t, "type", body.Questions[1].Name)
					assert.Equal(t, "contradiction", body.Questions[2].Name)
					if assert.Len(t, body.Questions[1].Choices, 2) {
						assert.Equal(t, "procedure", body.Questions[1].Choices[1].Value)
					}
				}
				choice := strings.ReplaceAll(choiceAnswer, "0.7", tc.choice)
				if tc.choice == "0.69" {
					choice = strings.Replace(choice, "0.3", "0.31", 1)
				}
				_, _ = io.WriteString(w, `{"model":"gpt-6-luna","answers":[`+choice+`,{"name":"contradiction","type":"predicate","probability":`+tc.conflict+`},`+strings.Replace(durableAnswer, "0.8", tc.durable, 1)+`]}`)
			})
			opts.Types = []string{"fact", "procedure"}
			d, err := Run(t.Context(), s, opts, "local", "")
			require.NoError(t, err)
			assert.Equal(t, "alpha", d.Machine)
			assert.Equal(t, "2026-03-08", d.Date)
			assert.Equal(t, "America/New_York", d.Timezone)
			assert.Equal(t, opts.Thresholds, d.Thresholds)
			require.Len(t, d.Findings, 1)
			f := d.Findings[0]
			assert.Equal(t, tc.decision, f.Decision)
			assert.Equal(t, "p", f.ComparedID)
			assert.Equal(t, "fact", f.Type)
			assert.Len(t, f.TypeProbabilities, 2)
			require.NotNil(t, f.TypeProbability)
			assert.InDelta(t, f.TypeProbabilities["fact"], *f.TypeProbability, 1e-8)
			assert.NotNil(t, f.Contradiction)
			assert.NotEmpty(t, f.Reason)
		})
	}
}

func TestDreamRetryAndOmittedQuestions(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}, {ID: "b"}}
	var calls atomic.Int32
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.NotContains(t, string(raw), `"choice"`)
		assert.NotContains(t, string(raw), `"contradiction"`)
		if calls.Add(1) == 2 {
			http.Error(w, "private", http.StatusTooManyRequests)
			return
		}
		_, _ = io.WriteString(w, durableResponse)
	})
	_, err := Run(t.Context(), s, opts, "alpha", "")
	require.ErrorContains(t, err, "429")
	assert.NotContains(t, err.Error(), "private")
	assert.Empty(t, s.days)
	got, err := Run(t.Context(), s, opts, "alpha", "")
	require.NoError(t, err)
	require.Len(t, got.Findings, 2)
	assert.Equal(t, "promoted", got.Findings[0].Decision)
	assert.Nil(t, got.Findings[0].TypeProbability)
	assert.Nil(t, got.Findings[0].Contradiction)
	opts.APIKey = ""
	again, err := Run(t.Context(), s, opts, "alpha", "")
	require.NoError(t, err)
	assert.Equal(t, got, again)
	assert.Equal(t, int32(4), calls.Load())
}

func TestDreamRejectBadResponses(t *testing.T) {
	for _, tc := range []struct {
		name, response string
		types          bool
	}{
		{"missing", `{"model":"gpt-6-luna","answers":[]}`, false},
		{"malformed", durableResponse + "private", false},
		{"too large", durableResponse + strings.Repeat(" ", 1<<20), false},
		{"duplicate", `{"model":"gpt-6-luna","answers":[` + durableAnswer + "," + durableAnswer + `]}`, true},
		{"wrong name", strings.Replace(durableResponse, "durable", "other", 1), false},
		{"null", strings.Replace(durableResponse, "0.8", "null", 1), false},
		{"out of range", strings.Replace(durableResponse, "0.8", "1.1", 1), false},
		{"choice not configured", `{"model":"gpt-6-luna","answers":[` + durableAnswer + "," + strings.ReplaceAll(choiceAnswer, "fact", "other") + `]}`, true},
		{"duplicate choice", `{"model":"gpt-6-luna","answers":[` + durableAnswer + "," + strings.ReplaceAll(choiceAnswer, "procedure", "fact") + `]}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newStore(t)
			s.current = []Candidate{{ID: "a"}}
			opts := options(t, func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, tc.response) })
			if tc.types {
				opts.Types = []string{"fact", "procedure"}
			}
			_, err := Run(t.Context(), s, opts, "alpha", "")
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "private")
			assert.Empty(t, s.days)
		})
	}
}

func TestDreamCatchUp(t *testing.T) {
	opts := options(t, nil)
	s := newStore(t)
	require.NoError(t, CatchUp(t.Context(), s, opts))
	assert.Equal(t, []string{"2026-03-08"}, s.writes)
	require.Len(t, s.starts, 1)
	assert.Equal(t, 23*time.Hour, s.ends[0].Sub(s.starts[0]))
	assert.Equal(t, "America/New_York", s.starts[0].Location().String())
	s.days["2026-03-05"] = Digest{Machine: "alpha", Date: "2026-03-05"}
	require.NoError(t, CatchUp(t.Context(), s, opts))
	assert.Equal(t, []string{"2026-03-08", "2026-03-06", "2026-03-07"}, s.writes)
	s = newStore(t)
	s.days["2024-01-01"] = Digest{Machine: "alpha", Date: "2024-01-01"}
	require.NoError(t, CatchUp(t.Context(), s, opts))
	require.Len(t, s.writes, 7)
	assert.Equal(t, "2026-03-02", s.writes[0])
}

func TestDreamGuards(t *testing.T) {
	s := newStore(t)
	opts := options(t, nil)
	for _, tc := range [][2]string{{"alpha", "2026-03-09"}, {"alpha", "bad"}, {"beta", ""}, {"", ""}} {
		_, err := Run(t.Context(), s, opts, tc[0], tc[1])
		require.ErrorIs(t, err, ErrInvalidInput)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, CatchUp(ctx, s, opts), context.Canceled)
	opts.Enabled = false
	require.NoError(t, CatchUp(t.Context(), nil, opts))
	_, err := Run(t.Context(), nil, opts, "alpha", "")
	require.ErrorIs(t, err, ErrDisabled)
	assert.Empty(t, s.starts)
}

func TestDreamConcurrent(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}}
	var calls atomic.Int32
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, durableResponse)
	})
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() {
			_, err := Run(t.Context(), s, opts, "alpha", "")
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	assert.Equal(t, int32(1), calls.Load())
	assert.Equal(t, []string{"2026-03-08"}, s.writes)
}

func TestDreamRefusal(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}}
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"model":"gpt-6-luna","answers":[{"type":"refusal","name":"durable"},`+choiceAnswer+`]}`)
	})
	opts.Types = []string{"fact", "procedure"}
	d, err := Run(t.Context(), s, opts, "alpha", "")
	require.NoError(t, err)
	require.Len(t, d.Findings, 1)
	assert.Nil(t, d.Findings[0].Durable)
	assert.Equal(t, "fact", d.Findings[0].Type)
	assert.Equal(t, "skipped", d.Findings[0].Decision)
	assert.Contains(t, d.Findings[0].Reason, "refused")
	assert.Equal(t, []string{"2026-03-08"}, s.writes)
}

func TestDreamCap(t *testing.T) {
	s := newStore(t)
	for i := range 101 {
		s.current = append(s.current, Candidate{ID: strconv.Itoa(i)})
	}
	var calls atomic.Int32
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, durableResponse)
	})
	got, err := Run(t.Context(), s, opts, "alpha", "")
	require.NoError(t, err)
	assert.True(t, got.Truncated)
	assert.Equal(t, int32(100), calls.Load())
	require.Len(t, got.Findings, 100)
	assert.Equal(t, "99", got.Findings[99].Candidate.ID)
}

func TestDreamNoRedirect(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}}
	var calls atomic.Int32
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Redirect(w, r, "/other", http.StatusTemporaryRedirect)
	})
	_, err := Run(t.Context(), s, opts, "alpha", "")
	require.ErrorContains(t, err, "307")
	assert.Equal(t, int32(1), calls.Load())
	assert.Empty(t, s.writes)
}

func TestDreamCancelRequest(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		cancel()
		_, _ = io.WriteString(w, durableResponse)
	})
	_, err := Run(ctx, s, opts, "alpha", "")
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, s.writes)
}

func TestDreamMissingKey(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "a"}}
	opts := options(t, nil)
	opts.APIKey = ""
	_, err := Run(t.Context(), s, opts, "alpha", "")
	require.ErrorContains(t, err, "api_key_env")
	assert.Empty(t, s.writes)
}

type conflictStore struct{ *testStore }

func (s conflictStore) SaveDreamDigest(ctx context.Context, d Digest) error {
	return s.testStore.SaveDreamDigest(ctx, Digest{Machine: d.Machine, Date: d.Date, Model: "winner"})
}

func TestDreamConflictingSave(t *testing.T) {
	s := conflictStore{newStore(t)}
	got, err := Run(t.Context(), s, options(t, nil), "alpha", "")
	require.NoError(t, err)
	assert.Equal(t, "winner", got.Model)
}

func TestDreamRetryFirstDayAfterRestart(t *testing.T) {
	store := newStore(t)
	store.current = []Candidate{{ID: "deleted", Project: "irrelevant", Text: "deleted evidence"}}
	failed := options(t, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "later", http.StatusServiceUnavailable)
	})
	require.ErrorContains(t, CatchUp(t.Context(), store, failed), "503")
	assert.Empty(t, store.writes)

	// Reopen the same archive after the evidence has been deleted.
	reopened := &testStore{path: store.path, days: store.days}
	next := options(t, nil)
	next.Now = func() time.Time { return time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC) }
	require.NoError(t, CatchUp(t.Context(), reopened, next))
	assert.Equal(t, []string{"2026-03-08", "2026-03-09"}, reopened.writes)
	assert.Empty(t, reopened.days["2026-03-08"].Findings)
	markers, err := filepath.Glob(store.path + ".dream.*.pending")
	require.NoError(t, err)
	assert.Empty(t, markers)
}

func TestDreamNoCrossProjectComparison(t *testing.T) {
	s := newStore(t)
	s.current = []Candidate{{ID: "new", Project: "one", SessionID: "new-session"}}
	s.days["2026-03-07"] = Digest{Machine: "alpha", Date: "2026-03-07", Findings: []Finding{{
		Candidate: Candidate{ID: "old", Project: "two", SessionID: "other-session", Text: "other evidence"}, Decision: "promoted",
	}}}
	opts := options(t, func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.NotContains(t, string(raw), "other evidence")
		assert.NotContains(t, string(raw), "contradiction")
		_, _ = io.WriteString(w, durableResponse)
	})
	got, err := Run(t.Context(), s, opts, "alpha", "")
	require.NoError(t, err)
	require.Len(t, got.Findings, 1)
	assert.Empty(t, got.Findings[0].ComparedID)
}
