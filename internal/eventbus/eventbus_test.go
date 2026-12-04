package eventbus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	commoneventing "github.com/heliantheon/common/eventing"
)

type stubStore struct {
	healthy    bool
	publishErr error
	lastSubj   string
	lastMsgID  string
	lastBody   []byte
}

func (s *stubStore) Publish(_ context.Context, subject, msgID string, payload []byte) error {
	s.lastSubj = subject
	s.lastMsgID = msgID
	s.lastBody = append([]byte(nil), payload...)
	return s.publishErr
}

func (s *stubStore) Healthy() bool {
	return s.healthy
}

func TestConfigLoadAndSubjectValidation(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "routes.yaml")
	yamlContent := `
routes:
  - name: chaos-mail-delivery
    event_type: com.heliantheon.chaos.mail.delivery.requested.v1
    source: urn:heliantheon:chaos:mail
    target: http://chaos.heliantheon-system.svc.cluster.local:18000/internal/events/mail-delivery
`
	if err := os.WriteFile(path, []byte(yamlContent), 0o600); err != nil {
		t.Fatalf("write temp config: %v", err)
	}

	cfg, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if cfg.Stream.Name != defaultStreamName || cfg.Stream.SubjectPrefix != defaultStreamPrefix {
		t.Fatalf("unexpected stream defaults: %#v", cfg.Stream)
	}
	if len(cfg.Routes) != 1 || cfg.Routes[0].Concurrency != defaultRouteConcurrency || cfg.Routes[0].MaxDeliver != defaultRouteMaxDeliver {
		t.Fatalf("unexpected route defaults: %#v", cfg.Routes)
	}

	subj, err := SubjectForType("ce", "com.heliantheon.aegis.challenge.initiated.v1")
	if err != nil || subj != "ce.com.heliantheon.aegis.challenge.initiated.v1" {
		t.Fatalf("SubjectForType() = (%q, %v)", subj, err)
	}
	for _, bad := range []string{"", "a.*.b", "a.>", "a..b", "a.b.", "a b"} {
		if _, err := SubjectForType("ce", bad); err == nil {
			t.Fatalf("SubjectForType(%q) expected error, got nil", bad)
		}
	}
}

func TestGatewayIngestAndHealth(t *testing.T) {
	store := &stubStore{healthy: true}
	gw := NewGateway(store, "ce", slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	healthReq, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+"/health", nil)
	if err != nil {
		t.Fatalf("build /health request error = %v", err)
	}
	resp, err := http.DefaultClient.Do(healthReq)
	if err != nil {
		t.Fatalf("GET /health error = %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status = %d, want 200", resp.StatusCode)
	}

	ev := commoneventing.NewEvent("com.heliantheon.aegis.challenge.initiated.v1", "ch-1", map[string]any{
		"channel": "user@example.com",
	})
	ev.Source = "urn:heliantheon:aegis:challenge"
	body, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/events", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", commoneventing.ContentTypeCloudEvents)
	postResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/events error = %v", err)
	}
	postResp.Body.Close()
	if postResp.StatusCode != http.StatusAccepted {
		t.Fatalf("POST /v1/events status = %d, want 202", postResp.StatusCode)
	}
	if store.lastSubj != "ce.com.heliantheon.aegis.challenge.initiated.v1" || store.lastMsgID != ev.ID {
		t.Fatalf("unexpected store publish: subject=%q msgID=%q", store.lastSubj, store.lastMsgID)
	}

	badReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/events", strings.NewReader(`{"specversion":"1.0"}`))
	if err != nil {
		t.Fatalf("build bad request: %v", err)
	}
	badResp, err := http.DefaultClient.Do(badReq)
	if err != nil {
		t.Fatalf("POST invalid event error = %v", err)
	}
	badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid event status = %d, want 400", badResp.StatusCode)
	}

	store.publishErr = errors.New("nats down")
	store.healthy = false
	failReq, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/v1/events", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build fail request: %v", err)
	}
	failResp, err := http.DefaultClient.Do(failReq)
	if err != nil {
		t.Fatalf("POST store error = %v", err)
	}
	failResp.Body.Close()
	if failResp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("store error status = %d, want 503", failResp.StatusCode)
	}
}

func TestDispatcherDeliverFilterAndBackoff(t *testing.T) {
	var gotCT string
	var gotBody []byte
	subSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotCT = r.Header.Get("Content-Type")
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer subSrv.Close()

	dispatcher, err := NewDispatcher(slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewDispatcher() error = %v", err)
	}

	route := RouteConfig{
		Name:           "chaos-mail-delivery",
		EventType:      "com.heliantheon.chaos.mail.delivery.requested.v1",
		Source:         "urn:heliantheon:chaos:mail",
		Target:         subSrv.URL,
		BackoffSeconds: []int{10, 30, 60},
		Timeout:        2 * time.Second,
	}

	raw := []byte(`{"specversion":"1.0","id":"1","type":"com.heliantheon.chaos.mail.delivery.requested.v1","source":"urn:heliantheon:chaos:mail"}`)
	match, err := ShouldDeliver(route, raw)
	if err != nil || !match {
		t.Fatalf("ShouldDeliver() = (%v, %v), want (true, nil)", match, err)
	}
	otherRaw := []byte(`{"specversion":"1.0","id":"2","type":"com.heliantheon.chaos.mail.delivery.requested.v1","source":"urn:other"}`)
	matchOther, err := ShouldDeliver(route, otherRaw)
	if err != nil || matchOther {
		t.Fatalf("ShouldDeliver(other) = (%v, %v), want (false, nil)", matchOther, err)
	}

	if err := dispatcher.Deliver(t.Context(), route, raw); err != nil {
		t.Fatalf("Deliver() error = %v", err)
	}
	if gotCT != commoneventing.ContentTypeCloudEvents || string(gotBody) != string(raw) {
		t.Fatalf("unexpected delivery: ct=%q body=%q", gotCT, string(gotBody))
	}

	if got := BackoffForAttempt(route, 1); got != 10*time.Second {
		t.Fatalf("BackoffForAttempt(1) = %v, want 10s", got)
	}
	if got := BackoffForAttempt(route, 2); got != 30*time.Second {
		t.Fatalf("BackoffForAttempt(2) = %v, want 30s", got)
	}
	if got := BackoffForAttempt(route, 99); got != 60*time.Second {
		t.Fatalf("BackoffForAttempt(99) = %v, want 60s", got)
	}
}
