package mcp

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"go.kenn.io/agentsview/internal/dream"
	"go.kenn.io/agentsview/internal/service"
)

const (
	ToolGetDreamDigest    = "get_dream_digest"
	ToolListDreamFindings = "list_dream_findings"
)

type dreamReadIn struct {
	Machine string `json:"machine" jsonschema:"Exact machine identity."`
	Date    string `json:"date,omitempty" jsonschema:"Digest date (YYYY-MM-DD). Omit for the latest stored digest for this machine."`
}

func addDreamTools(s *mcp.Server, dreams service.DreamService, readOnly *mcp.ToolAnnotations) {
	mcp.AddTool(s, &mcp.Tool{
		Name:        ToolGetDreamDigest,
		Description: "Read a stored daily dream digest for one machine. Includes evidence, probabilities, thresholds, and decisions.",
		Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in dreamReadIn) (*mcp.CallToolResult, dream.Digest, error) {
		digest, err := dreams.DreamDigest(ctx, in.Machine, in.Date)
		return nil, digest, err
	})
	mcp.AddTool(s, &mcp.Tool{
		Name:        ToolListDreamFindings,
		Description: "Read the findings of a stored dream digest for one machine.",
		Annotations: readOnly,
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in dreamReadIn) (*mcp.CallToolResult, service.DreamFindings, error) {
		findings, err := dreams.DreamFindings(ctx, in.Machine, in.Date)
		return nil, findings, err
	})
}
