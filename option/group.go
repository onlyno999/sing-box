package option

import "github.com/sagernet/sing/common/json/badoption"

type SelectorOutboundOptions struct {
	Outbounds                 []string `json:"outbounds"`
	Default                   string   `json:"default,omitempty"`
	InterruptExistConnections bool     `json:"interrupt_exist_connections,omitempty"`
}

type URLTestOutboundOptions struct {
	Outbounds                 []string           `json:"outbounds"`
	URL                       string             `json:"url,omitempty"`
	Interval                  badoption.Duration `json:"interval,omitempty"`
	Tolerance                 uint16             `json:"tolerance,omitempty"`
	IdleTimeout               badoption.Duration `json:"idle_timeout,omitempty"`
	InterruptExistConnections bool               `json:"interrupt_exist_connections,omitempty"`
	// Race (NekoBox++ fork addition): TCP dials race the three
	// best-measured members in parallel; the first connection
	// that comes up wins and is returned immediately.
	Race bool `json:"race,omitempty"`
	// RaceCount (NekoBox++ fork addition): how many best-measured
	// members race one new TCP connection. 0 or unset means 3.
	RaceCount int `json:"race_count,omitempty"`
}
