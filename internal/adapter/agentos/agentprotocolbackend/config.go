// Package agentprotocolbackend adapts any Agent Protocol v2 HTTP+SSE server
// (such as LangGraph / DeepAgents servers) into an AgentOS streaming backend.
package agentprotocolbackend

import (
	"fmt"
	"net/url"
	"strings"
	"time"

	agentos "github.com/TekkenSteve/GoAgent/agentos/control"
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

const (
	_defaultUserHeader           = "X-User-Id"
	_defaultStreamResumeAttempts = 5
	_defaultCommandTimeout       = 30 * time.Second
	_defaultMaxSSEEventSize      = 2 * 1024 * 1024
)

// Config describes one Agent Protocol v2 HTTP+SSE external backend.
type Config struct {
	Name                 string
	Endpoint             string
	DefaultAssistantID   string
	AssistantIDMap       map[string]string
	UserHeader           string
	Headers              map[string]string
	StreamResumeAttempts int
	CommandTimeout       time.Duration
}

// Ref returns the public AgentOS backend reference.
func (c *Config) Ref() agentos.BackendRef {
	return agentos.BackendRef{
		Kind: agentos.BackendKindAgentProtocol,
		Name: c.Name,
	}
}

func (c *Config) withDefaults() {
	c.Name = strings.TrimSpace(c.Name)
	c.Endpoint = strings.TrimRight(strings.TrimSpace(c.Endpoint), "/")
	c.DefaultAssistantID = strings.TrimSpace(c.DefaultAssistantID)
	c.UserHeader = strings.TrimSpace(c.UserHeader)

	if c.UserHeader == "" {
		c.UserHeader = _defaultUserHeader
	}

	if c.StreamResumeAttempts <= 0 {
		c.StreamResumeAttempts = _defaultStreamResumeAttempts
	}

	if c.CommandTimeout <= 0 {
		c.CommandTimeout = _defaultCommandTimeout
	}
}

func (c *Config) validate() error {
	if c.Name == "" {
		return fmt.Errorf("%w: agent protocol backend name is required", agentoscore.ErrInvalidBackendRef)
	}

	if c.Endpoint == "" {
		return fmt.Errorf("%w: agent protocol backend endpoint is required", agentoscore.ErrInvalidBackendRef)
	}

	parsed, err := url.Parse(c.Endpoint)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return fmt.Errorf("%w: invalid agent protocol backend endpoint %q", agentoscore.ErrInvalidBackendRef, c.Endpoint)
	}

	if c.DefaultAssistantID == "" {
		return fmt.Errorf("%w: agent protocol default assistant id is required", agentoscore.ErrInvalidBackendRef)
	}

	return nil
}

func (c *Config) endpoint(path string) string {
	return c.Endpoint + path
}

func (c *Config) assistantIDFor(taskType string) string {
	trimmed := strings.TrimSpace(taskType)
	if trimmed != "" && len(c.AssistantIDMap) > 0 {
		if mapped := strings.TrimSpace(c.AssistantIDMap[trimmed]); mapped != "" {
			return mapped
		}
	}

	return c.DefaultAssistantID
}
