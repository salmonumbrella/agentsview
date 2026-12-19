package servicehttp_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
	"go.kenn.io/agentsview/internal/servicehttp"
)

func TestInvocationIdentityHTTP(t *testing.T) {
	for _, tc := range []struct {
		name            string
		version, status int
		wantReads       int
	}{
		{"current", service.InvocationIdentityAPIVersion, 200, 1},
		{"older", service.InvocationIdentityAPIVersion - 1, 200, 0},
		{"missing", service.InvocationIdentityAPIVersion, 503, 1},
		{"probe", service.InvocationIdentityAPIVersion, 500, 0},
		{"failure", service.InvocationIdentityAPIVersion, 500, 1},
		{"malformed", service.InvocationIdentityAPIVersion, 200, 1},
		{"empty", service.InvocationIdentityAPIVersion, 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/api/v1/version":
					if tc.name == "probe" {
						http.Error(w, "fixture-token fixture-key fixture-fingerprint", 500)
						return
					}
					fmt.Fprintf(w, `{"api_version":%d}`, tc.version)
				case "/api/v1/invocations/identity":
					reads++
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "Bearer fixture-token", r.Header.Get("Authorization"))
					w.WriteHeader(tc.status)
					if tc.name == "malformed" {
						fmt.Fprint(w, `{"archive_id":123,"principal":"fixture-fingerprint","secret":"fixture-token fixture-key"}`)
					} else if tc.name == "empty" {
						fmt.Fprint(w, `{}`)
					} else if tc.status == 200 {
						fmt.Fprint(w, `{"archive_id":"remote-archive","principal":"remote-principal"}`)
					} else {
						fmt.Fprint(w, `{"error":"fixture-token fixture-key fixture-fingerprint"}`)
					}
				default:
					assert.Fail(t, "unexpected request", r.URL.Path)
				}
			}))
			t.Cleanup(ts.Close)
			backend := servicehttp.NewHTTPBackend(ts.URL, "fixture-token", false, "")
			pair, err := backend.InvocationIdentity(service.WithPrincipal(t.Context(), "local-principal"))
			assert.Equal(t, tc.wantReads, reads, "identity requests")
			switch {
			case tc.version < service.InvocationIdentityAPIVersion:
				require.ErrorContains(t, err, "API version")
			case tc.status == 503:
				require.ErrorIs(t, err, db.ErrArchiveIDMissing)
			case tc.status != 200 || tc.name == "malformed" || tc.name == "empty":
				require.Error(t, err)
				for _, secret := range []string{"fixture-token", "fixture-key", "fixture-fingerprint"} {
					assert.NotContains(t, err.Error(), secret)
				}
			default:
				require.NoError(t, err)
				require.NotNil(t, pair)
				assert.Equal(t, "remote-principal", pair.Principal)
				assert.Equal(t, "remote-archive", pair.ArchiveID)
			}
		})
	}
}
