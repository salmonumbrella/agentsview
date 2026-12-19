package servicehttp

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

func (b *httpBackend) InvocationIdentity(ctx context.Context) (*service.InvocationIdentity, error) {
	if err := b.requireAPIVersion(ctx, service.InvocationIdentityAPIVersion, "invocation identity"); err != nil {
		return nil, err
	}
	api, err := b.apiClient(b.client)
	if err != nil {
		return nil, err
	}
	response, err := api.GetAPIV1InvocationsIdentityWithResponse(ctx)
	if response == nil {
		return nil, err
	}
	// Do not include remote error bodies or decode errors: they may echo credentials.
	if response.HTTPResponse.StatusCode == http.StatusServiceUnavailable {
		return nil, db.ErrArchiveIDMissing
	}
	if response.HTTPResponse.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("invocation identity: HTTP %d", response.HTTPResponse.StatusCode)
	}
	if err != nil || response.JSON200 == nil || response.JSON200.ArchiveID == "" || response.JSON200.Principal == "" {
		return nil, errors.New("invocation identity response invalid")
	}
	return response.JSON200, nil
}
