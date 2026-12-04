// Package eventing adapts Chaos CloudEvents to github.com/heliantheon/common/eventing.
package eventing

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	commoneventing "github.com/heliantheon/common/eventing"
)

const defaultPublishTimeout = 10 * time.Second

// Publisher sends CloudEvents to a configured eventing HTTP endpoint.
type Publisher struct {
	client *commoneventing.Client
}

// NewPublisher creates a Publisher targeting the given HTTP/HTTPS endpoint.
func NewPublisher(endpoint string) (*Publisher, error) {
	client, err := commoneventing.New(commoneventing.Config{
		Endpoint: endpoint,
		Timeout:  defaultPublishTimeout,
	})
	if err != nil {
		return nil, err
	}
	return &Publisher{client: client}, nil
}

// Publish returns only after the eventing endpoint acknowledges the HTTP request.
func (p *Publisher) Publish(ctx context.Context, event cloudevents.Event) error {
	payload := commoneventing.Event{
		SpecVersion:     event.SpecVersion(),
		ID:              event.ID(),
		Type:            event.Type(),
		Source:          event.Source(),
		Subject:         event.Subject(),
		DataContentType: event.DataContentType(),
	}
	if !event.Time().IsZero() {
		payload.Time = event.Time().UTC().Format(time.RFC3339Nano)
	}
	if raw := event.Data(); len(raw) > 0 {
		payload.Data = json.RawMessage(raw)
	}
	if err := p.client.Publish(ctx, payload); err != nil {
		return fmt.Errorf("publish cloud event: %w", err)
	}
	return nil
}
