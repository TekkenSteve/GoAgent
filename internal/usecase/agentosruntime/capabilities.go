package agentosruntime

import (
	agentoscore "github.com/TekkenSteve/GoAgent/agentos/core"
)

// SignalSupported reports whether a backend may receive this signal. User
// messages have their own capability; every other signal type rides the
// generic signal channel. A backend that does not describe its capabilities
// supports nothing optional — the gate fails closed rather than forward a
// signal that may be silently dropped.
func SignalSupported(backend AgentBackend, signal *agentoscore.Signal) bool {
	capable, ok := backend.(CapableBackend)
	if !ok {
		return false
	}

	caps := capable.Capabilities()

	if signal.Type == agentoscore.SignalUserMessage {
		return caps.SupportsSignalUserMessage
	}

	return caps.SupportsSignal
}

// ControlSupported is the ControlRequest counterpart. The operation set is
// closed (ValidateControlRequest ran first); an operation outside it
// supports nothing.
func ControlSupported(backend AgentBackend, operation agentoscore.ControlOperation) bool {
	capable, ok := backend.(CapableBackend)
	if !ok {
		return false
	}

	caps := capable.Capabilities()

	switch operation {
	case agentoscore.ControlPause:
		return caps.SupportsPause
	case agentoscore.ControlResume:
		return caps.SupportsResume
	case agentoscore.ControlCancel:
		return caps.SupportsCancel
	default:
		return false
	}
}
