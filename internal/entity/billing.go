package entity

// Money represents a legacy floating-point monetary amount in USD used by
// stream usage payloads (new metering uses integer micro-USD in UsageFact).
type Money float64
