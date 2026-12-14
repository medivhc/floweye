package model

import "time"

type ValueKind string

const (
	Gauge   ValueKind = "gauge"
	Counter ValueKind = "counter"
)

// Sample is the W-02 skeleton of the future protocol sample.
type Sample struct {
	NodeID string            `json:"node_id"`
	Metric string            `json:"metric"`
	Dims   map[string]string `json:"dims,omitempty"`
	Kind   ValueKind         `json:"kind"`
	TS     time.Time         `json:"ts"`
	Value  float64           `json:"value"`
}

type Node struct {
	ID       string            `json:"id"`
	Hostname string            `json:"hostname"`
	Platform string            `json:"platform"`
	Labels   map[string]string `json:"labels,omitempty"`
}
