package postgres

import (
	"context"

	"go.kenn.io/agentsview/internal/db"
	"go.kenn.io/agentsview/internal/peerlink"
	"go.kenn.io/agentsview/internal/readbase"
)

// peerRows seeks time spans through idx_messages_activity_timestamp.
func (s *Store) peerRows() readbase.PeerRows {
	return readbase.PeerRows{Querier: s.pg, Dialect: db.PostgresQueryDialect()}
}

// PeerSends implements peerlink.Source.
func (s *Store) PeerSends(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return s.peerRows().PeerSends(ctx, span)
}

// PeerReceipts implements peerlink.Source.
func (s *Store) PeerReceipts(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return s.peerRows().PeerReceipts(ctx, span)
}

// PeerSends implements peerlink.Source with public session IDs.
func (h *HostedStore) PeerSends(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return h.readPeerRows(ctx, span, (*Store).PeerSends)
}

// PeerReceipts implements peerlink.Source with public session IDs.
func (h *HostedStore) PeerReceipts(ctx context.Context, span peerlink.Span) ([]peerlink.Row, error) {
	return h.readPeerRows(ctx, span, (*Store).PeerReceipts)
}

func (h *HostedStore) readPeerRows(
	ctx context.Context, span peerlink.Span,
	read func(*Store, context.Context, peerlink.Span) ([]peerlink.Row, error),
) ([]peerlink.Row, error) {
	return hostedMapped(ctx, h, func(h *HostedStore) ([]peerlink.Row, error) {
		if span.SessionID != "" {
			target, err := h.resolve(ctx, span.SessionID)
			if err != nil || target.SessionID == "" {
				return nil, err
			}
			span.SessionID = target.SessionID
		}
		return read(h.physical, ctx, span)
	}, func(rows *[]peerlink.Row, r *hostedRefs) {
		for i := range *rows {
			r.add(&(*rows)[i].SessionID)
		}
	})
}
