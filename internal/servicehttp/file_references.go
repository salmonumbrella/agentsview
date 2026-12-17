package servicehttp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"

	"go.kenn.io/agentsview/internal/apiclient"
	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/service"
)

func (b *httpBackend) FileReferences(ctx context.Context, id string) (service.FileReferencesResult, error) {
	api, err := b.apiClient(b.client)
	if err != nil {
		return service.FileReferencesResult{}, err
	}
	response, err := api.GetAPIV1SessionsIDFileReferencesWithResponse(ctx, &apiclient.GetAPIV1SessionsIDFileReferencesRequestOptions{PathParams: &apiclient.GetAPIV1SessionsIDFileReferencesPath{ID: url.PathEscape(id)}})
	if response == nil {
		return service.FileReferencesResult{}, err
	}
	if response.HTTPResponse.StatusCode == http.StatusNotFound {
		// Keep the transport marker so callers treat a missing session as a
		// rejected request rather than a failed daemon.
		return service.FileReferencesResult{}, fmt.Errorf("%w: %w", service.ErrSessionNotFound, errHTTPNotFound)
	}
	if err := serviceResponseError(response.HTTPResponse, response.Body, err); err != nil {
		return service.FileReferencesResult{}, err
	}
	if response.JSON200 == nil {
		return service.FileReferencesResult{}, errors.New("file references: empty response")
	}
	return *response.JSON200, nil
}

func (b *httpBackend) FileReferencesByDigest(ctx context.Context, digest string, offset, limit int) (db.FileDigestResult, error) {
	api, err := b.apiClient(b.client)
	if err != nil {
		return db.FileDigestResult{}, err
	}
	response, err := api.GetAPIV1FileReferencesByDigestSha256WithResponse(ctx,
		&apiclient.GetAPIV1FileReferencesByDigestSha256RequestOptions{
			PathParams: &apiclient.GetAPIV1FileReferencesByDigestSha256Path{Sha256: digest},
			Query:      &apiclient.GetAPIV1FileReferencesByDigestSha256Query{Limit: new(int64(limit)), Offset: new(int64(offset))},
		})
	if response == nil {
		return db.FileDigestResult{}, err
	}
	if err := serviceResponseError(response.HTTPResponse, response.Body, err); err != nil {
		return db.FileDigestResult{}, err
	}
	if response.JSON200 == nil {
		return db.FileDigestResult{}, errors.New("file digest lookup: empty response")
	}
	return *response.JSON200, nil
}
