package redis

import (
	"encoding/json"
	"time"
)

// Envelope preserves durable job metadata understood by the db3 Redis queue.
// Data is the application-owned JSON value and chained jobs carry their own data.
type Envelope struct {
	UUID        string          `json:"uuid"`
	DisplayName string          `json:"displayName"`
	Job         string          `json:"job"`
	MaxTries    int             `json:"maxTries"`
	Backoff     json.RawMessage `json:"backoff,omitempty"`
	RetryUntil  *float64        `json:"retryUntil,omitempty"`
	Data        json.RawMessage `json:"data"`
	Origin      json.RawMessage `json:"origin,omitempty"`
	RetryOf     json.RawMessage `json:"retryOf,omitempty"`
	Chained     []ChainedJob    `json:"chained,omitempty"`
}

// ChainedJob names a serialized follow-up and any work that follows it.
type ChainedJob struct {
	Job         string          `json:"job"`
	DisplayName string          `json:"displayName,omitempty"`
	Data        json.RawMessage `json:"data"`
	Chained     []ChainedJob    `json:"chained,omitempty"`
}

// Job is one leased delivery. Keep the returned value for renewal or settlement.
type Job struct {
	ID       string
	Queue    string
	Attempts int
	Payload  Envelope
	lease    lease
}

type lease struct {
	id, queue, token string
	payload          json.RawMessage
}

// Failure describes one terminal record retained for inspection or replay.
type Failure struct {
	ID         string    `json:"id"`
	Connection string    `json:"connection"`
	Queue      string    `json:"queue"`
	Payload    Envelope  `json:"payload"`
	Exception  string    `json:"exception"`
	FailedAt   time.Time `json:"failedAt"`
}

type record struct {
	Queue       string          `json:"queue"`
	Attempts    int             `json:"attempts"`
	Payload     json.RawMessage `json:"payload"`
	AvailableAt float64         `json:"availableAt"`
	ReservedAt  *float64        `json:"reservedAt"`
	CreatedAt   float64         `json:"createdAt"`
}
