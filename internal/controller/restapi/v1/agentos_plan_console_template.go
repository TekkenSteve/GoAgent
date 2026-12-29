package v1

import _ "embed"

// NEUTRAL is the CSS class name for the neutral gray visual state used by plan console controls and badges.
const NEUTRAL = "neutral"

//go:embed templates/agentos_plan_console.html
var agentOSPlanConsoleHTML string
