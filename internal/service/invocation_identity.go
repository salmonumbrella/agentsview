package service

import (
	"context"

	"go.kenn.io/agentsview/internal/db"
)

// InvocationIdentityAPIVersion is reserved for identity after the model lookup.
const InvocationIdentityAPIVersion = 81

// InvocationIdentity binds a caller to the archive this service reads.
type InvocationIdentity struct {
	ArchiveID string `json:"archive_id"`
	Principal string `json:"principal"`
}

type principalContextKey struct{}

// WithPrincipal carries the authenticated transport principal to a direct service.
func WithPrincipal(ctx context.Context, principal string) context.Context {
	return context.WithValue(ctx, principalContextKey{}, principal)
}

func principalFromContext(ctx context.Context) string {
	principal, _ := ctx.Value(principalContextKey{}).(string)
	if principal == "" {
		return "anonymous"
	}
	return principal
}

func (b *directBackend) InvocationIdentity(ctx context.Context) (*InvocationIdentity, error) {
	id, err := b.db.GetArchiveID(ctx)
	if err != nil {
		return nil, err
	}
	if id == "" {
		return nil, db.ErrArchiveIDMissing
	}
	return &InvocationIdentity{ArchiveID: id, Principal: principalFromContext(ctx)}, nil
}
