package write

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ErrCanceled reports that the user declined a confirmation prompt.
var ErrCanceled = errors.New("canceled by the user")

// confirm asks the user to approve a risky action. Clients that support
// elicitation prompt the user, whatever the model passed as confirmed: the
// first call returns ask, an input-required result the client answers by
// calling again with the user's response (SEP-2322; the SDK bridges older
// clients). The response is keyed by a hash of message, so a changed set
// of objects is asked about afresh. Other clients need confirmed, which
// the model sets after showing the user what will happen.
//
// payload is the write's body (patch, manifest, changes) when the message
// doesn't show it: it is hashed into the confirmation id, so an approval
// covers only the exact change that was shown.
func (s *Tools) confirm(req *mcp.CallToolRequest, message string, payload []byte, confirmed bool) (proceed bool, ask *mcp.CallToolResult, err error) {
	if req == nil || req.Session == nil || !supportsElicitation(req.Session) {
		if !confirmed {
			return false, nil, fmt.Errorf("%s\nThis needs confirmation: show the user what will happen, then call again with confirm: true", message)
		}
		return true, nil, nil
	}
	id := confirmID(message, payload)
	if req.Params != nil {
		if resp, ok := req.Params.InputResponses[id]; ok {
			if r, ok := resp.(*mcp.ElicitResult); ok && r.Action == "accept" {
				return true, nil, nil
			}
			return false, nil, ErrCanceled
		}
	}
	return false, &mcp.CallToolResult{InputRequests: mcp.InputRequestMap{id: &mcp.ElicitParams{
		Message:         message,
		RequestedSchema: map[string]any{"type": "object", "properties": map[string]any{}},
	}}}, nil
}

func supportsElicitation(ss *mcp.ServerSession) bool {
	p := ss.InitializeParams()
	return p != nil && p.Capabilities != nil && p.Capabilities.Elicitation != nil
}

func dryRunSuffix(dryRun bool) string {
	if dryRun {
		return " (server dry run)"
	}
	return ""
}

// confirmID keys a confirmation to its message and payload.
func confirmID(message string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(message))
	h.Write([]byte{0})
	h.Write(payload)
	return "confirm-" + hex.EncodeToString(h.Sum(nil)[:8])
}
