package agentprotocolbackend

import (
	"encoding/json"
	"strings"

	"github.com/TekkenSteve/GoAgent/internal/entity"
)

const (
	_methodMessages       = "messages"
	_methodInputRequested = "input.requested"
	_methodLifecycle      = "lifecycle"
)

func isSubagentNamespace(ns []string) bool {
	for _, seg := range ns {
		if strings.HasPrefix(seg, "tools:") {
			return true
		}
	}

	return false
}

// mapMessageEnvelope translates one Agent Protocol "messages" envelope into
// zero or more GoAgent canonical entity stream events.
func mapMessageEnvelope(env *streamEnvelope) []entity.StreamEvent {
	if env == nil || isSubagentNamespace(env.Params.Namespace) {
		return nil
	}

	var data map[string]any
	if err := json.Unmarshal(env.Params.Data, &data); err != nil {
		return nil
	}

	switch stringField(data, "event") {
	case "content-block-delta":
		return mapContentBlockDelta(data)
	case "content-block-start":
		return mapContentBlockStart(data)
	case "content-block-finish":
		return mapContentBlockFinish(data)
	default:
		return nil
	}
}

func mapContentBlockDelta(data map[string]any) []entity.StreamEvent {
	delta, ok := data["delta"].(map[string]any)
	if !ok {
		return nil
	}

	switch stringField(delta, "type") {
	case "text-delta":
		return mapTextDelta(delta)
	case "reasoning-delta", "thinking-delta":
		return mapReasoningDelta(delta)
	case "block-delta", "legacy-block-delta":
		return mapToolCallDelta(delta)
	default:
		return nil
	}
}

func mapTextDelta(delta map[string]any) []entity.StreamEvent {
	text := stringField(delta, "text")
	if text == "" {
		return nil
	}

	return []entity.StreamEvent{
		&entity.TextDeltaEvent{
			BaseEvent: entity.BaseEvent{
				Source:      entity.SourceLLM,
				Phase:       entity.PhaseDelta,
				ContentType: entity.ContentText,
			},
			Content: text,
		},
	}
}

func mapReasoningDelta(delta map[string]any) []entity.StreamEvent {
	text := stringField(delta, "text")
	if text == "" {
		text = stringField(delta, "reasoning")
	}

	if text == "" {
		return nil
	}

	return []entity.StreamEvent{
		&entity.ReasoningDeltaEvent{
			BaseEvent: entity.BaseEvent{
				Source:      entity.SourceLLM,
				Phase:       entity.PhaseDelta,
				ContentType: entity.ContentReasoning,
			},
			Reasoning: text,
		},
	}
}

func mapToolCallDelta(delta map[string]any) []entity.StreamEvent {
	fields, ok := delta["fields"].(map[string]any)
	if !ok || stringField(fields, "type") != "tool_call_chunk" {
		return nil
	}

	argsDelta := stringField(fields, "args")
	if argsDelta == "" {
		return nil
	}

	return []entity.StreamEvent{
		&entity.ToolCallDeltaEvent{
			BaseEvent: entity.BaseEvent{
				Source:      entity.SourceLLM,
				Phase:       entity.PhaseDelta,
				ContentType: entity.ContentToolCall,
			},
			ToolCallID:     stringField(fields, "id"),
			ArgumentsDelta: argsDelta,
		},
	}
}

func mapContentBlockStart(data map[string]any) []entity.StreamEvent {
	block, ok := data["content"].(map[string]any)
	if !ok || !isToolBlockType(block) {
		return nil
	}

	callID := stringField(block, "id")
	name := stringField(block, "name")

	if name == "" && callID == "" {
		return nil
	}

	return []entity.StreamEvent{
		&entity.ToolCallStartEvent{
			BaseEvent: entity.BaseEvent{
				Source:      entity.SourceLLM,
				Phase:       entity.PhaseStart,
				ContentType: entity.ContentToolCall,
			},
			ToolCallID: callID,
			ToolName:   name,
		},
	}
}

func mapContentBlockFinish(data map[string]any) []entity.StreamEvent {
	block, ok := data["content"].(map[string]any)
	if !ok || !isToolBlockType(block) {
		return nil
	}

	return []entity.StreamEvent{
		&entity.ToolCallFinishEvent{
			BaseEvent: entity.BaseEvent{
				Source:      entity.SourceLLM,
				Phase:       entity.PhaseFinish,
				ContentType: entity.ContentToolCall,
			},
			ToolCallID: stringField(block, "id"),
			ToolName:   stringField(block, "name"),
			Arguments:  marshalToolArgs(block["args"]),
		},
	}
}

func marshalToolArgs(raw any) string {
	if raw == nil {
		return ""
	}

	if strArgs, ok := raw.(string); ok {
		return strArgs
	}

	encoded, err := json.Marshal(raw)
	if err != nil {
		return ""
	}

	return string(encoded)
}

func isToolBlockType(block map[string]any) bool {
	switch stringField(block, "type") {
	case "tool_call", "tool_call_chunk", "server_tool_call", "server_tool_call_chunk":
		return true
	default:
		return false
	}
}

func parseInputRequested(env *streamEnvelope) []pendingInterrupt {
	if env == nil {
		return nil
	}

	var raw []map[string]any
	if err := json.Unmarshal(env.Params.Data, &raw); err != nil {
		return nil
	}

	out := make([]pendingInterrupt, 0, len(raw))

	for _, entry := range raw {
		id := stringField(entry, "interrupt_id")
		if id == "" {
			continue
		}

		payload := entry["payload"]
		if payload == nil {
			payload = entry["value"]
		}

		out = append(out, pendingInterrupt{
			InterruptID: id,
			Value:       entry["value"],
			Payload:     payload,
		})
	}

	return out
}

func parseLifecycleTerminal(env *streamEnvelope) string {
	if env == nil || len(env.Params.Namespace) > 0 {
		return ""
	}

	var data map[string]any
	if err := json.Unmarshal(env.Params.Data, &data); err != nil {
		return ""
	}

	status := stringField(data, "event")
	if status == "" {
		status = stringField(data, "status")
	}

	switch status {
	case "completed":
		return "success"
	case "failed":
		return "error"
	case "interrupted":
		return "interrupted"
	default:
		return ""
	}
}

func interruptPrompt(interrupts []pendingInterrupt) string {
	for _, req := range interrupts {
		m, ok := req.Payload.(map[string]any)
		if !ok {
			continue
		}

		if q := strings.TrimSpace(stringField(m, "question")); q != "" {
			return q
		}

		if p := strings.TrimSpace(stringField(m, "prompt")); p != "" {
			return p
		}
	}

	return "Additional input is required"
}

func agentErrorEvent(msg string) *entity.AgentErrorEvent {
	return &entity.AgentErrorEvent{
		BaseEvent: entity.BaseEvent{
			Source:      entity.SourceSystem,
			Phase:       entity.PhaseError,
			ContentType: entity.ContentStatus,
		},
		ErrorMessage: msg,
	}
}
