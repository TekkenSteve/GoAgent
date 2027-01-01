package agentprotocolbackend_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
	agentosstream "github.com/TekkenSteve/GoAgent/agentos/stream"
	"github.com/TekkenSteve/GoAgent/internal/adapter/agentos/agentprotocolbackend"
	"github.com/stretchr/testify/require"
)

type recordingPublisher struct {
	mu     sync.Mutex
	events []*agentosstream.Event
}

func (p *recordingPublisher) Publish(_ context.Context, _ *agentosstream.Handle, ev *agentosstream.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.events = append(p.events, ev)

	return nil
}

func (p *recordingPublisher) Close() error { return nil }

func (p *recordingPublisher) eventTypes() []agentosstream.EventType {
	p.mu.Lock()
	defer p.mu.Unlock()

	out := make([]agentosstream.EventType, 0, len(p.events))
	for _, ev := range p.events {
		out = append(out, ev.Type)
	}

	return out
}

func writeJSON(t *testing.T, w http.ResponseWriter, body string) {
	t.Helper()

	w.Header().Set("Content-Type", "application/json")
	_, err := w.Write([]byte(body))
	require.NoError(t, err)
}

func waitLifecycle(t *testing.T, b *agentprotocolbackend.Backend, runID, want string) agentos.RunStatus {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, err := b.Status(t.Context(), runID)
		require.NoError(t, err)

		if st.LifecycleState == want {
			return st
		}

		time.Sleep(15 * time.Millisecond)
	}

	st, err := b.Status(t.Context(), runID)
	require.NoError(t, err)
	t.Fatalf("timed out waiting for lifecycle %q, got %q (reason=%q)", want, st.LifecycleState, st.Reason)

	return agentos.RunStatus{}
}

type streamingMockServer struct {
	mu             sync.Mutex
	streamCalls    int
	seenUserHeader string
	seenAssistant  string
	seenSince      float64
}

func (m *streamingMockServer) handler(t *testing.T) http.Handler {
	t.Helper()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.seenUserHeader = r.Header.Get("X-User-Id")
		m.mu.Unlock()

		switch {
		case strings.HasSuffix(r.URL.Path, "/commands"):
			m.handleCommand(t, w, r)
		case strings.HasSuffix(r.URL.Path, "/stream/events"):
			m.handleStream(t, w, r)
		case strings.HasSuffix(r.URL.Path, "/state"):
			writeJSON(t, w, `{"values":{"final_status":"success","final_cards":[{"front":"Q","back":"A"}]}}`)
		default:
			http.NotFound(w, r)
		}
	})
}

func (m *streamingMockServer) handleCommand(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()

	var cmd struct {
		Params struct {
			AssistantID string `json:"assistant_id"`
		} `json:"params"`
	}
	require.NoError(t, json.NewDecoder(r.Body).Decode(&cmd))

	m.mu.Lock()
	m.seenAssistant = cmd.Params.AssistantID
	m.mu.Unlock()

	writeJSON(t, w, `{"type":"result","result":{"run_id":"remote-run-1"}}`)
}

func (m *streamingMockServer) handleStream(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()

	var body map[string]any
	require.NoError(t, json.NewDecoder(r.Body).Decode(&body))

	m.mu.Lock()
	m.streamCalls++
	call := m.streamCalls

	if s, ok := body["since"].(float64); ok {
		m.seenSince = s
	}

	m.mu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")

	if call == 1 {
		_, err := fmt.Fprint(w, "data: {\"type\":\"event\",\"seq\":1,\"method\":\"messages\",\"params\":{\"data\":{\"event\":\"content-block-delta\",\"delta\":{\"type\":\"text-delta\",\"text\":\"Hello \"}},\"namespace\":[]}}\n\n")
		require.NoError(t, err)

		return
	}

	frames := []string{
		"data: {\"type\":\"event\",\"seq\":2,\"method\":\"messages\",\"params\":{\"data\":{\"event\":\"content-block-delta\",\"delta\":{\"type\":\"text-delta\",\"text\":\"world\"}},\"namespace\":[]}}\n\n",
		"data: {\"type\":\"event\",\"seq\":3,\"method\":\"messages\",\"params\":{\"data\":{\"event\":\"content-block-start\",\"content\":{\"type\":\"tool_call_chunk\",\"id\":\"tc-1\",\"name\":\"emit_cards\"}},\"namespace\":[]}}\n\n",
		"data: {\"type\":\"event\",\"seq\":4,\"method\":\"messages\",\"params\":{\"data\":{\"event\":\"content-block-finish\",\"content\":{\"type\":\"tool_call\",\"id\":\"tc-1\",\"name\":\"emit_cards\",\"args\":{\"count\":2}}},\"namespace\":[]}}\n\n",
		"data: {\"type\":\"event\",\"seq\":5,\"method\":\"lifecycle\",\"params\":{\"data\":{\"event\":\"completed\"},\"namespace\":[]}}\n\n",
	}

	for _, frame := range frames {
		_, err := fmt.Fprint(w, frame)
		require.NoError(t, err)
	}
}

func TestBackend_StreamingTurnCursorResumeAndTenantHeader(t *testing.T) {
	t.Parallel()

	mock := &streamingMockServer{}
	srv := httptest.NewServer(mock.handler(t))
	t.Cleanup(srv.Close)

	pub := &recordingPublisher{}
	backend, err := agentprotocolbackend.NewBackend(srv.Client(), nil, pub, nil, nil, &agentprotocolbackend.Config{
		Name:                 "langgraph-main",
		Endpoint:             srv.URL,
		DefaultAssistantID:   "kardcraft_main",
		AssistantIDMap:       map[string]string{"card_template": "card_template_graph"},
		StreamResumeAttempts: 2,
	})
	require.NoError(t, err)

	st, err := backend.Start(t.Context(), &agentos.RunSpec{
		RunID:       "run-1",
		ThreadID:    "sess-1",
		AccountID:   "user-42",
		UserMessage: "Make flashcards about FSRS",
		Input:       map[string]any{"task_type": "card_template"},
		Backend:     agentos.BackendRef{Kind: agentos.BackendKindAgentProtocol, Name: "langgraph-main"},
	})
	require.NoError(t, err)
	require.Equal(t, "running", st.LifecycleState)

	final := waitLifecycle(t, backend, "run-1", "completed")
	require.Equal(t, "run-1", final.RunID)

	mock.mu.Lock()
	require.Equal(t, "user-42", mock.seenUserHeader)
	require.Equal(t, "card_template_graph", mock.seenAssistant)
	require.InEpsilon(t, float64(1), mock.seenSince, 1e-9)
	require.Equal(t, 2, mock.streamCalls)
	mock.mu.Unlock()

	types := pub.eventTypes()
	require.Contains(t, types, agentosstream.EventRunStarted)
	require.Contains(t, types, agentosstream.EventTextMessageContent)
	require.Contains(t, types, agentosstream.EventToolCallStart)
	require.Contains(t, types, agentosstream.EventRunFinished)
}

type hitlMockServer struct {
	mu              sync.Mutex
	turn            int
	seenRespondID   string
	seenRespondText string
}

func (m *hitlMockServer) handler(t *testing.T) http.Handler {
	t.Helper()

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/commands"):
			m.handleCommand(t, w, r)
		case strings.HasSuffix(r.URL.Path, "/stream/events"):
			m.handleStream(t, w)
		case strings.HasSuffix(r.URL.Path, "/state"):
			writeJSON(t, w, `{"values":{"final_status":"success"}}`)
		default:
			http.NotFound(w, r)
		}
	})
}

func (m *hitlMockServer) handleCommand(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()

	var cmd struct {
		Method string `json:"method"`
		Params struct {
			InterruptID string `json:"interrupt_id"`
			Response    string `json:"response"`
		} `json:"params"`
	}
	require.NoError(t, json.NewDecoder(r.Body).Decode(&cmd))

	m.mu.Lock()
	m.turn++

	if cmd.Method == "input.respond" {
		m.seenRespondID = cmd.Params.InterruptID
		m.seenRespondText = cmd.Params.Response
	}

	tNum := m.turn
	m.mu.Unlock()

	writeJSON(t, w, fmt.Sprintf(`{"type":"result","result":{"run_id":"remote-%d"}}`, tNum))
}

func (m *hitlMockServer) handleStream(t *testing.T, w http.ResponseWriter) {
	t.Helper()

	m.mu.Lock()
	tNum := m.turn
	m.mu.Unlock()

	w.Header().Set("Content-Type", "text/event-stream")

	if tNum == 1 {
		_, err := fmt.Fprint(w, "data: {\"type\":\"event\",\"seq\":1,\"method\":\"input.requested\",\"params\":{\"data\":[{\"interrupt_id\":\"int-99\",\"value\":{\"question\":\"Which chapter?\"}}],\"namespace\":[]}}\n\n")
		require.NoError(t, err)
		_, err = fmt.Fprint(w, "data: {\"type\":\"event\",\"seq\":2,\"method\":\"lifecycle\",\"params\":{\"data\":{\"event\":\"interrupted\"},\"namespace\":[]}}\n\n")
		require.NoError(t, err)

		return
	}

	_, err := fmt.Fprint(w, "data: {\"type\":\"event\",\"seq\":3,\"method\":\"messages\",\"params\":{\"data\":{\"event\":\"content-block-delta\",\"delta\":{\"type\":\"text-delta\",\"text\":\"Done!\"}},\"namespace\":[]}}\n\n")
	require.NoError(t, err)
	_, err = fmt.Fprint(w, "data: {\"type\":\"event\",\"seq\":4,\"method\":\"lifecycle\",\"params\":{\"data\":{\"event\":\"completed\"},\"namespace\":[]}}\n\n")
	require.NoError(t, err)
}

func TestBackend_HITLInterruptAndSignalResume(t *testing.T) {
	t.Parallel()

	mock := &hitlMockServer{}
	srv := httptest.NewServer(mock.handler(t))
	t.Cleanup(srv.Close)

	backend, err := agentprotocolbackend.NewBackend(srv.Client(), nil, nil, nil, nil, &agentprotocolbackend.Config{
		Name:               "langgraph-hitl",
		Endpoint:           srv.URL,
		DefaultAssistantID: "kardcraft_main",
	})
	require.NoError(t, err)

	_, err = backend.Start(t.Context(), &agentos.RunSpec{
		RunID:       "run-hitl",
		ThreadID:    "sess-hitl",
		AccountID:   "user-1",
		UserMessage: "Make cards",
		Backend:     agentos.BackendRef{Kind: agentos.BackendKindAgentProtocol, Name: "langgraph-hitl"},
	})
	require.NoError(t, err)

	waiting := waitLifecycle(t, backend, "run-hitl", "waiting_input")
	require.Equal(t, "Which chapter?", waiting.Reason)

	require.NoError(t, backend.Signal(t.Context(), "run-hitl", &agentoscore.Signal{
		Type:    agentoscore.SignalUserMessage,
		Payload: map[string]any{"content": "Chapter 3 only"},
	}))

	waitLifecycle(t, backend, "run-hitl", "completed")

	mock.mu.Lock()
	require.Equal(t, "int-99", mock.seenRespondID)
	require.Equal(t, "Chapter 3 only", mock.seenRespondText)
	mock.mu.Unlock()
}

func TestBackend_ControlCancel(t *testing.T) {
	t.Parallel()

	var (
		mu         sync.Mutex
		cancelPath string
	)

	blockStream := make(chan struct{})

	t.Cleanup(func() { close(blockStream) })

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/commands"):
			writeJSON(t, w, `{"type":"result","result":{"run_id":"remote-cancel-1"}}`)
		case strings.HasSuffix(r.URL.Path, "/cancel"):
			mu.Lock()
			cancelPath = r.URL.Path
			mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		case strings.HasSuffix(r.URL.Path, "/stream/events"):
			w.Header().Set("Content-Type", "text/event-stream")

			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}

			select {
			case <-r.Context().Done():
			case <-blockStream:
			}
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)

	backend, err := agentprotocolbackend.NewBackend(srv.Client(), nil, nil, nil, nil, &agentprotocolbackend.Config{
		Name:               "langgraph-cancel",
		Endpoint:           srv.URL,
		DefaultAssistantID: "kardcraft_main",
	})
	require.NoError(t, err)

	_, err = backend.Start(t.Context(), &agentos.RunSpec{
		RunID:     "run-c",
		ThreadID:  "sess-c",
		AccountID: "user-9",
		Backend:   agentos.BackendRef{Kind: agentos.BackendKindAgentProtocol, Name: "langgraph-cancel"},
	})
	require.NoError(t, err)

	require.NoError(t, backend.Control(t.Context(), "run-c", &agentoscore.ControlRequest{
		Operation: agentoscore.ControlCancel,
		Metadata:  map[string]string{"reason": "user stopped"},
	}))

	st, err := backend.Status(t.Context(), "run-c")
	require.NoError(t, err)
	require.Equal(t, "canceled", st.LifecycleState)

	mu.Lock()
	require.Contains(t, cancelPath, "/runs/remote-cancel-1/cancel")
	mu.Unlock()
}
