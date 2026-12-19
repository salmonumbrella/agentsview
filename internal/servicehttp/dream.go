package servicehttp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"

	"go.kenn.io/agentsview/internal/apiclient"
	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/service"
)

var errDreamUnsupported = fmt.Errorf("%w: this daemon does not serve dream digests", errHTTPNotFound)

func (b *httpBackend) SupportsDream() bool { return b.dream }

func (b *httpBackend) DreamDigest(ctx context.Context, machine, date string) (dream.Digest, error) {
	if err := service.ValidateDreamScope(machine, date); err != nil {
		return dream.Digest{}, err
	}
	api, err := b.apiClient(b.client)
	if err != nil {
		return dream.Digest{}, err
	}
	query := &apiclient.GetAPIV1DreamDigestQuery{Machine: machine, Date: optString(date)}
	res, err := api.GetAPIV1DreamDigestWithResponse(ctx, &apiclient.GetAPIV1DreamDigestRequestOptions{Query: query})
	if res == nil {
		return dream.Digest{}, err
	}
	return dreamReadResponse(res.HTTPResponse, res.Body, res.JSON200, err)
}

func (b *httpBackend) DreamFindings(ctx context.Context, machine, date string) (service.DreamFindings, error) {
	if err := service.ValidateDreamScope(machine, date); err != nil {
		return service.DreamFindings{}, err
	}
	api, err := b.apiClient(b.client)
	if err != nil {
		return service.DreamFindings{}, err
	}
	query := &apiclient.GetAPIV1DreamFindingsQuery{Machine: machine, Date: optString(date)}
	res, err := api.GetAPIV1DreamFindingsWithResponse(ctx, &apiclient.GetAPIV1DreamFindingsRequestOptions{Query: query})
	if res == nil {
		return service.DreamFindings{}, err
	}
	return dreamReadResponse(res.HTTPResponse, res.Body, res.JSON200, err)
}

// RunDream sends a write to the selected daemon and never falls back to a
// different archive. The caller's context controls the long-running request.
func RunDream(ctx context.Context, baseURL, token, machine, date string) (dream.Digest, error) {
	if err := service.ValidateDreamScope(machine, date); err != nil {
		return dream.Digest{}, err
	}
	api, err := apiclient.NewHTTPClient(baseURL, token, nil)
	if err != nil {
		return dream.Digest{}, err
	}
	body := &apiclient.PostAPIV1DreamRunBody{Machine: machine, Date: optString(date)}
	res, err := api.PostAPIV1DreamRunWithResponse(ctx, &apiclient.PostAPIV1DreamRunRequestOptions{Body: body})
	if res == nil {
		return dream.Digest{}, err
	}
	if res.HTTPResponse.StatusCode == http.StatusNotImplemented {
		return dream.Digest{}, fmt.Errorf("%w: %s", errHTTPNotImplemented, notImplementedMessage(res.Body))
	}
	return dreamResponse(res.HTTPResponse, res.Body, res.JSON200, err)
}

func dreamReadResponse[T any](response *http.Response, body []byte, result *T, err error) (T, error) {
	var zero T
	// Older daemons can serve their frontend for an unknown GET route.
	contentType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.StatusCode == http.StatusOK && contentType == "text/html" {
		return zero, errDreamUnsupported
	}
	value, err := dreamResponse(response, body, result, err)
	if errors.Is(err, errHTTPNotFound) {
		if notImplementedMessage(body) == service.ErrDreamDigestNotFound.Error() {
			return zero, service.ErrDreamDigestNotFound
		}
		return zero, errDreamUnsupported
	}
	return value, err
}

func dreamResponse[T any](response *http.Response, body []byte, result *T, err error) (T, error) {
	var zero T
	if err := serviceResponseError(response, body, err); err != nil {
		return zero, err
	}
	if result == nil {
		return zero, io.ErrUnexpectedEOF
	}
	return *result, nil
}
