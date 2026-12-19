package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/requestsign"
	"go.kenn.io/agentsview/internal/testutil"
)

type identityStore struct {
	db.Store
	id  string
	err error
}

func (s identityStore) GetArchiveID(context.Context) (string, error) { return s.id, s.err }
func (identityStore) ReadOnly() bool                                 { return true }

type identityPair struct {
	ArchiveID string `json:"archive_id"`
	Principal string `json:"principal"`
}

func readIdentity(t *testing.T, h http.Handler, token string) identityPair {
	t.Helper()
	r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/invocations/identity", nil)
	r.Header.Set("Authorization", "Bearer "+token)
	r.Host = "127.0.0.1:0"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	assert.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var pair identityPair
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
	assert.True(t, strings.HasPrefix(first.Principal, "bearer:"))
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
	for _, pair := range []identityPair{first, rotated} {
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
	store := &identityStore{id: "archive-one"}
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
	read := func(id string, secret []byte, status int) identityPair {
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
			return identityPair{}
		}
		var pair identityPair
		require.NoError(t, json.UnmarshalRead(response.Body, &pair))
		assert.NotContains(t, pair.Principal, string(secret))
		assert.NotContains(t, pair.Principal, s.cfg.AuthToken)
		return pair
	}
	var logs bytes.Buffer
	old := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(old) })
	first := read("reader-one", secret, http.StatusOK)
	assert.Equal(t, first, read("reader-one", secret, http.StatusOK))
	assert.True(t, strings.HasPrefix(first.Principal, "reader:reader-one:"))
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
	store.err = db.ErrArchiveIDMissing
	read("reader-two", secret, http.StatusServiceUnavailable)
	store.err = errors.New("fixture-fingerprint " + s.cfg.AuthToken + " " + string(secret))
	read("reader-two", secret, http.StatusInternalServerError)
	for _, value := range []string{s.cfg.AuthToken, string(secret), first.Principal, second.Principal, third.Principal, fourth.Principal} {
		assert.NotContains(t, logs.String(), value)
	}
	for _, pair := range []identityPair{first, second, third, fourth} {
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
	s.registerInvocationIdentityRoutes()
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
		assert.NotContains(t, w.Body.String(), "fixture-token")
		assert.NotContains(t, w.Body.String(), "principal")
	}
}
