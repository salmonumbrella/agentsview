package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/dbtest"
	"go.kenn.io/agentsview/internal/invocationtest"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/requestsign"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
	"go.kenn.io/agentsview/internal/testutil"
)

type identityStore struct {
	db.Store
	id  string
	err error
}

func (s identityStore) GetArchiveID(context.Context) (string, error) { return s.id, s.err }
func (identityStore) ReadOnly() bool                                 { return true }

func readIdentity(t *testing.T, h http.Handler, token string) service.InvocationIdentity {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Host = "127.0.0.1:0"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var pair service.InvocationIdentity
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &pair))
	assert.NotEmpty(t, pair.ArchiveID)
	assert.NotContains(t, w.Body.String(), token)
	return pair
}

func TestInvocationIdentityBearerAndAnonymous(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })
	s := newRoutedTestServerWithStore(t, identityStore{id: "archive-one"})
	s.cfg.RequireAuth = true
	s.cfg.AuthToken = "fixture-bearer-one"
	h := s.Handler()
	first := readIdentity(t, h, s.cfg.AuthToken)
	assert.Equal(t, first, readIdentity(t, h, s.cfg.AuthToken))
	assert.Equal(t, "bearer:c2e654d67564daefcc287eb433b5168a", first.Principal)
	// A separate daemon using the same store and credentials returns the same pair.
	second := newRoutedTestServerWithStore(t, identityStore{id: "archive-one"})
	second.cfg.RequireAuth = true
	second.cfg.AuthToken = s.cfg.AuthToken
	assert.Equal(t, first, readIdentity(t, second.Handler(), second.cfg.AuthToken))
	s.cfg.AuthToken = "fixture-bearer-two"
	rotated := readIdentity(t, h, s.cfg.AuthToken)
	assert.NotEqual(t, first.Principal, rotated.Principal)
	s.cfg.RequireAuth = false
	anonymous := readIdentity(t, h, "ignored-bearer")
	assert.Equal(t, "anonymous", anonymous.Principal)
	assert.Equal(t, first.ArchiveID, anonymous.ArchiveID)
	for _, secret := range []string{"fixture-bearer-one", "fixture-bearer-two", first.Principal, rotated.Principal} {
		assert.NotContains(t, logs.String(), secret)
	}
	for _, pair := range []service.InvocationIdentity{first, rotated} {
		for _, fp := range strings.Split(pair.Principal, ":")[1:] {
			assert.NotContains(t, logs.String(), fp)
		}
	}
}

func TestInvocationIdentityAuthenticationSnapshot(t *testing.T) {
	s := newRoutedTestServerWithStore(t, identityStore{id: "archive-one"})
	s.cfg.RequireAuth = true
	s.cfg.AuthToken = "before-rotation"
	first := readIdentity(t, s.Handler(), s.cfg.AuthToken)
	h := s.authMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.cfg.AuthToken = "after-rotation"
		s.mu.Unlock()
		pair, err := s.InvocationIdentity(r.Context())
		if !assert.NoError(t, err) {
			return
		}
		assert.Equal(t, first.Principal, pair.Principal)
		w.Header().Set("Cache-Control", "no-store")
		assert.NoError(t, json.MarshalWrite(w, pair))
	}))
	assert.Equal(t, first, readIdentity(t, h, "before-rotation"))
}

func TestInvocationIdentityErrorsAndFreshness(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"missing", db.ErrArchiveIDMissing, 503},
		{"store", errors.New("fixture-token fixture-key fixture-fingerprint"), 500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			old := log.Writer()
			log.SetOutput(&logs)
			t.Cleanup(func() { log.SetOutput(old) })
			s := newRoutedTestServerWithStore(t, identityStore{err: tc.err})
			called := false
			s.ingestionFreshness = ingestionFreshnessFunc(func(context.Context) bool { called = true; return false })
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
			r.Host = "127.0.0.1:0"
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, r)
			assert.Equal(t, tc.status, w.Code, w.Body.String())
			assert.True(t, called)
			assert.True(t, archiveSessionRead(r))
			assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
			for _, secret := range []string{"fixture-token", "fixture-key", "fixture-fingerprint"} {
				assert.NotContains(t, w.Body.String(), secret)
				assert.NotContains(t, logs.String(), secret)
			}
		})
	}
}

func TestInvocationIdentityRestrictedCredentials(t *testing.T) {
	store := &identityStore{Store: dbtest.OpenTestDB(t), id: "archive-one"}
	s := newRoutedTestServerWithStore(t, store)
	s.cfg.AuthToken = "signed-bearer-one"
	var handler http.Handler
	ts := httptest.NewTLSServer(stripExternalPrefix("/signed", &handler))
	t.Cleanup(ts.Close)
	dir := testutil.PrivateTempDir(t)
	replayPath := filepath.Join(dir, "replay.db")
	require.NoError(t, requestsign.InitReplay(t.Context(), replayPath))
	keyPath := filepath.Join(dir, "key")
	secret := []byte(strings.Repeat("a", 64))
	testutil.WritePrivateFile(t, keyPath, base64.StdEncoding.EncodeToString(secret))
	policyPath := filepath.Join(dir, "policy.json")
	writePolicy := func(id string) {
		policy := requestsign.Policy{ExternalURL: ts.URL + "/signed", ReplayDB: replayPath, Keys: []requestsign.PolicyKey{{ID: id, File: keyPath, Grant: "reader"}}}
		data, err := json.Marshal(policy)
		require.NoError(t, err)
		testutil.WritePrivateFile(t, policyPath, string(data))
	}
	writePolicy("reader-one")
	var err error
	handler, closeState, err := s.RestrictedHandler(t.Context(), policyPath)
	require.NoError(t, err)
	t.Cleanup(func() { ts.Close(); assert.NoError(t, closeState()) })
	read := func(id string, secret []byte, status int) service.InvocationIdentity {
		signer, err := requestsign.NewSigner(ts.URL+"/signed", requestsign.Key{ID: id, Secret: secret})
		require.NoError(t, err)
		client, err := signer.Client(ts.Client())
		require.NoError(t, err)
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/signed/api/v1/invocations/identity", nil)
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+s.cfg.AuthToken)
		response, err := client.Do(r)
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, status, response.StatusCode)
		assert.Equal(t, "no-store", response.Header.Get("Cache-Control"))
		if status != http.StatusOK {
			var body strings.Builder
			_, err := io.Copy(&body, response.Body)
			require.NoError(t, err)
			for _, credential := range []string{s.cfg.AuthToken, id, string(secret), "fixture-fingerprint"} {
				assert.NotContains(t, body.String(), credential)
			}
			return service.InvocationIdentity{}
		}
		var pair service.InvocationIdentity
		require.NoError(t, json.UnmarshalRead(response.Body, &pair))
		assert.NotContains(t, pair.Principal, string(secret))
		assert.NotContains(t, pair.Principal, s.cfg.AuthToken)
		return pair
	}
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, ts.URL+"/signed/api/v1/invocations/identity", nil)
	require.NoError(t, err)
	unsigned, err := ts.Client().Do(req)
	require.NoError(t, err)
	unsigned.Body.Close()
	assert.GreaterOrEqual(t, unsigned.StatusCode, 400)
	assert.Equal(t, "no-store", unsigned.Header.Get("Cache-Control"))
	first := read("reader-one", secret, http.StatusOK)
	assert.Equal(t, first, read("reader-one", secret, http.StatusOK))
	assert.Equal(t, "reader:reader-one:0aebb863f547ffb912ef77bc6ec23a9f:d5ad0975676712832ca46da41c843709", first.Principal)
	signer, err := requestsign.NewSigner(ts.URL+"/signed", requestsign.Key{ID: "reader-one", Secret: secret})
	require.NoError(t, err)
	client, err := signer.Client(ts.Client())
	require.NoError(t, err)
	checkLookupPair(t, client, ts.URL+"/signed", s.cfg.AuthToken, first, &logs)
	writePolicy("reader-two")
	second := read("reader-two", secret, http.StatusOK)
	assert.NotEqual(t, first.Principal, second.Principal)
	secret = []byte(strings.Repeat("b", 64))
	testutil.WritePrivateFile(t, keyPath, base64.StdEncoding.EncodeToString(secret))
	third := read("reader-two", secret, http.StatusOK)
	assert.NotEqual(t, second.Principal, third.Principal)
	s.mu.Lock()
	s.cfg.AuthToken = "signed-bearer-two"
	s.mu.Unlock()
	fourth := read("reader-two", secret, http.StatusOK)
	assert.NotEqual(t, third.Principal, fourth.Principal)
	s.cfg.RequireAuth = true
	bearer := readIdentity(t, s.Handler(), s.cfg.AuthToken)
	assert.NotEqual(t, fourth.Principal, bearer.Principal)
	assert.Equal(t, first.ArchiveID, fourth.ArchiveID)
	mainHandler := s.Handler()
	main := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Host = "127.0.0.1:0"
		mainHandler.ServeHTTP(w, r)
	}))
	t.Cleanup(main.Close)
	checkLookupPair(t, main.Client(), main.URL, s.cfg.AuthToken, bearer, &logs)
	store.err = db.ErrArchiveIDMissing
	read("reader-two", secret, http.StatusServiceUnavailable)
	store.err = errors.New("fixture-fingerprint " + s.cfg.AuthToken + " " + string(secret))
	read("reader-two", secret, http.StatusInternalServerError)
	for _, value := range []string{s.cfg.AuthToken, string(secret), first.Principal, second.Principal, third.Principal, fourth.Principal} {
		assert.NotContains(t, logs.String(), value)
	}
	for _, pair := range []service.InvocationIdentity{first, second, third, fourth} {
		for _, credential := range strings.Split(pair.Principal, ":")[1:] {
			assert.NotContains(t, logs.String(), credential)
		}
	}
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodHead} {
		assert.False(t, restrictedOperation("reader", method, "/api/v1/invocations/identity"))
	}
}

func TestInvocationIdentityHumaErrorNoStore(t *testing.T) {
	s := newTestServerMinimal(t, 0)
	s.cfg.Host = "127.0.0.1"
	s.mux = http.NewServeMux()
	s.api = humago.New(s.mux, s.humaConfig())
	s.api.UseMiddleware(func(ctx huma.Context, _ func(huma.Context)) {
		require.NoError(t, huma.WriteErr(s.api, ctx, http.StatusUnprocessableEntity, "invalid request", errors.New("fixture-token fixture-key fixture-fingerprint")))
	})
	s.registerInvocationRoutes()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
	r.Host = "127.0.0.1:0"
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	assert.JSONEq(t, `{"error":"invocation identity request failed"}`, w.Body.String())
}

func TestInvocationIdentityRejectsUnverifiedCredentials(t *testing.T) {
	s := newRoutedTestServerWithStore(t, identityStore{id: "archive-one"})
	s.cfg.RequireAuth = true
	s.cfg.AuthToken = "valid-fixture-token"
	for _, token := range []string{"", "forged-fixture-token"} {
		r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Host = "127.0.0.1:0"
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, r)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
		assert.NotContains(t, w.Body.String(), "fixture-token")
		assert.NotContains(t, w.Body.String(), "principal")
	}
}

const (
	mismatchJSON = `{"state":"unavailable","reason":"archive_mismatch"}`
	lookupFields = `"agent":"codex","session_id":"private-session","call_id":"private-call","at":"2026-01-01T10:00:01Z"`
)

func checkLookupPair(t *testing.T, client *http.Client, base, token string, pair service.InvocationIdentity, logs *bytes.Buffer) {
	t.Helper()
	for _, tc := range []struct{ fields, want string }{
		{"", `{"state":"unavailable","reason":"session_not_found"}`},
		{`,"archive_id":"` + pair.ArchiveID + `","principal":"` + pair.Principal + `"`, `{"state":"unavailable","reason":"session_not_found"}`},
		{`,"archive_id":"` + pair.ArchiveID + `","principal":"anonymous"`, mismatchJSON},
		{`,"archive_id":"other","principal":"` + pair.Principal + `"`, mismatchJSON},
	} {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+invocationModelPath, strings.NewReader("{"+lookupFields+tc.fields+"}"))
		require.NoError(t, err)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		before := logs.Len()
		resp, err := client.Do(r)
		require.NoError(t, err)
		data, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		require.NoError(t, err)
		assert.Equal(t, 200, resp.StatusCode)
		assert.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
		assert.JSONEq(t, tc.want, string(data))
		if tc.want == mismatchJSON {
			assert.Empty(t, logs.String()[before:])
		} else {
			assert.Contains(t, logs.String()[before:], "POST "+invocationModelPath)
		}
	}
}

func TestInvocationMismatchBeforeFreshness(t *testing.T) {
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })
	// No backing store: any session read fails the test.
	store := &identityStore{id: "archive-one"}
	s := newRoutedTestServerWithStore(t, store)
	s.ingestionFreshness = ingestionFreshnessFunc(func(context.Context) bool { assert.Fail(t, "unexpected freshness wait"); return false })
	h := s.Handler()
	for _, fields := range []string{
		`"archive_id":"archive-one"`, `"principal":"anonymous"`, `"principal":null`, `"archive_id":null`,
		`"principal":null,"archive_id":null`, `"Principal":"wrong","archive_id":"archive-one"`,
		`"ARCHIVE_ID":"wrong","principal":"anonymous"`, `"principal":"","archive_id":"archive-one"`,
		`"principal":"wrong","principal":"anonymous","archive_id":"archive-one"`,
		`"archive_id":"wrong","archive_id":"archive-one","principal":"anonymous"`,
		`"archive_id":"archive-one","principal":"anonymous","PRINCIPAL":"wrong"`,
	} {
		w := postPair(t, h, "{"+lookupFields+","+fields+"}")
		assert.Equal(t, 400, w.Code, fields)
	}
	before := logs.Len()
	for _, fields := range []string{
		`"archive_id":"private-archive","principal":"anonymous"`, `"archive_id":"archive-one","principal":"private-principal"`,
	} {
		w := postPair(t, h, "{"+lookupFields+","+fields+"}")
		assert.Equal(t, 200, w.Code)
		assert.JSONEq(t, mismatchJSON, w.Body.String())
	}
	assert.Empty(t, logs.String()[before:])
	store.err = errors.New("private-error")
	w := postPair(t, h, "{"+lookupFields+`,"archive_id":"archive-one","principal":"anonymous"}`)
	assert.Equal(t, 503, w.Code)
	assert.NotContains(t, w.Body.String(), "private-error")
	for _, value := range []string{"private-", "archive-one", "anonymous"} {
		assert.NotContains(t, logs.String(), value)
	}
}

func postPair(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, invocationModelPath, strings.NewReader(body))
	r.Host = "127.0.0.1:0"
	r.RemoteAddr = "127.0.0.1:1234"
	r.Header.Set("Origin", "http://127.0.0.1:0")
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	return w
}

func TestInvocationBodyReadTimeout(t *testing.T) {
	h := newRoutedTestServerWithStore(t, identityStore{}).Handler()
	for _, tc := range []struct {
		err    error
		status int
	}{
		{os.ErrDeadlineExceeded, http.StatusRequestTimeout},
		{errors.New("private-error"), http.StatusInternalServerError},
		{&http.MaxBytesError{Limit: 10}, http.StatusRequestEntityTooLarge},
	} {
		body := io.MultiReader(strings.NewReader("private-input"), iotest.ErrReader(tc.err))
		r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, invocationModelPath, body)
		r.RemoteAddr = "127.0.0.1:1234"
		r.Host = "127.0.0.1:0"
		r.Header.Set("Origin", "http://127.0.0.1:0")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		assert.Equal(t, tc.status, w.Code)
		assert.JSONEq(t, `{"error":"invalid invocation model request"}`, w.Body.String())
	}
}

func TestInvocationPairBody(t *testing.T) {
	s := newRoutedTestServerWithStore(t, identityStore{id: "archive-one"})
	body := "{ " + lookupFields + `, "archive_id":"archive-one","principal":"anonymous" }`
	body += strings.Repeat(" ", 4096-len(body))
	var got []byte
	h := invocationCachePolicy(s.invocationPairMiddleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var err error
		got, err = io.ReadAll(r.Body)
		assert.NoError(t, err)
	})))
	postPair(t, h, body)
	assert.Equal(t, body, string(got))
	large := `{"principal":"wrong"}` + strings.Repeat(" ", 5000)
	assert.Equal(t, 413, postPair(t, h, large).Code)
	assert.Equal(t, body, string(got))
	for _, tc := range []struct {
		body   string
		status int
	}{
		{large, 413}, {`{"principal":"private-value"`, 400}, {"{" + lookupFields + `,"principal":42}`, 400},
	} {
		w := postPair(t, s.Handler(), tc.body)
		assert.Equal(t, tc.status, w.Code)
		assert.NotContains(t, w.Body.String(), "private-")
	}
}

func TestInvocationPairSchema(t *testing.T) {
	s := newRoutedTestServerWithStore(t, identityStore{})
	api := s.api.OpenAPI()
	schema := api.Paths[invocationModelPath].Post.RequestBody.Content["application/json"].Schema
	if schema.Ref != "" {
		schema = api.Components.Schemas.SchemaFromRef(schema.Ref)
	}
	for _, tc := range []struct {
		fields string
		valid  bool
	}{
		{"", true},
		{`,"archive_id":"a","principal":"p"`, true},
		{`,"archive_id":"a"`, false},
		{`,"principal":"p"`, false},
		{`,"archive_id":"","principal":"p"`, false},
		{`,"archive_id":"a","principal":""`, false},
	} {
		var body map[string]any
		require.NoError(t, json.Unmarshal([]byte("{"+lookupFields+tc.fields+"}"), &body))
		result := &huma.ValidateResult{}
		huma.Validate(api.Components.Schemas, schema, &huma.PathBuffer{}, huma.ModeWriteToServer, body, result)
		assert.Equal(t, tc.valid, len(result.Errors) == 0, "%s: %v", tc.fields, result.Errors)
	}
	assert.ElementsMatch(t, []string{"agent", "session_id", "at", "call_id", "archive_id", "principal"}, slices.Collect(maps.Keys(schema.Properties)))
	for _, field := range []string{"archive_id", "principal"} {
		require.NotNil(t, schema.Properties[field])
		assert.Equal(t, "string", schema.Properties[field].Type)
		assert.NotContains(t, schema.Required, field)
	}
}

type deadlineIdentityStore struct {
	identityStore
	t *testing.T
}

func (s deadlineIdentityStore) GetArchiveID(ctx context.Context) (string, error) {
	deadline, ok := ctx.Deadline()
	assert.True(s.t, ok)
	assert.LessOrEqual(s.t, time.Until(deadline), time.Second)
	return "", context.DeadlineExceeded
}

func TestInvocationIdentityDeadline(t *testing.T) {
	s := newRoutedTestServerWithStore(t, deadlineIdentityStore{t: t})
	s.cfg.WriteTimeout = time.Second
	h := s.Handler()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
	r.Host = "127.0.0.1:0"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	assert.Equal(t, 503, w.Code)
	w = postPair(t, h, "{"+lookupFields+`,"archive_id":"one","principal":"anonymous"}`)
	assert.Equal(t, 503, w.Code)
}

func TestInvocationBoundRecorded(t *testing.T) {
	a := dbtest.OpenTestDB(t)
	raw, batch := invocationtest.Transcript(t, parser.AgentCodex)
	_, err := a.WriteSessionBatchAtomic(t.Context(), []db.SessionBatchWrite{batch})
	require.NoError(t, err)
	archiveID, err := a.GetArchiveID(t.Context())
	require.NoError(t, err)
	store := &identityStore{Store: a, id: archiveID}
	h := newRoutedTestServerWithStore(t, store).Handler()
	pair := readIdentity(t, h, "ignored")
	for _, tc := range []struct {
		at, call string
		want     service.InvocationModelResult
	}{
		{"2026-01-01T10:00:01.500Z", "unverified", service.InvocationModelResult{State: "recorded", Agent: "codex", Model: "model-0", MatchedBy: "window"}},
		// A matching call ID cannot disambiguate overlapping models.
		{"2026-01-01T10:00:02.500Z", "invocation-call-1", service.InvocationModelResult{State: "unavailable", Reason: "ambiguous"}},
	} {
		body := fmt.Sprintf(`{"agent":"codex","session_id":"%s","call_id":"%s","at":"%s","archive_id":"%s","principal":"%s"}`, raw, tc.call, tc.at, pair.ArchiveID, pair.Principal)
		store.err = context.DeadlineExceeded
		assert.Equal(t, 503, postPair(t, h, body).Code)
		store.err = nil
		w := postPair(t, h, body)
		require.Equal(t, 200, w.Code)
		var result service.InvocationModelResult
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		assert.Equal(t, tc.want, result, tc.at)
	}
}

func TestInvocationModelBoundTransport(t *testing.T) {
	// No backing store: any session read fails the test.
	store := &identityStore{id: "archive-one"}
	s := newRoutedTestServerWithStore(t, store)
	s.cfg.RequireAuth = true
	s.cfg.AuthToken = "fixture-token"
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	client := servicehttp.NewHTTPBackendForServer(srv.URL, s.cfg.AuthToken, servicehttp.HTTPServerCapabilities{APIVersion: 81})
	pair, err := client.InvocationIdentity(t.Context())
	require.NoError(t, err)
	require.Equal(t, "archive-one", pair.ArchiveID)
	store.id = "archive-two"
	result, err := client.InvocationModel(t.Context(), service.InvocationModelRequest{
		Agent: "codex", SessionID: "example", At: "2026-01-01T10:00:01Z", ExpectedIdentity: pair,
	})
	require.NoError(t, err)
	assert.Equal(t, &service.InvocationModelResult{State: "unavailable", Reason: "archive_mismatch"}, result)
}
