package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/gin-gonic/gin"

	cryptoutil "github.com/heliantheons/common/crypto"
	commoneventing "github.com/heliantheons/common/eventing"
)

type recordingMailEventConsumer struct {
	event cloudevents.Event
}

func (c *recordingMailEventConsumer) HandleEvent(_ context.Context, event cloudevents.Event) error {
	c.event = event
	return nil
}

func TestMailEventEndpointRequiresValidKeryxSignature(t *testing.T) {
	gin.SetMode(gin.TestMode)

	pub, priv, err := cryptoutil.GenerateEd25519KeyPair()
	if err != nil {
		t.Fatalf("GenerateEd25519KeyPair() error = %v", err)
	}
	signer, err := cryptoutil.NewEd25519Signer("keryx-2026-01", priv)
	if err != nil {
		t.Fatalf("NewEd25519Signer() error = %v", err)
	}
	verifier, err := cryptoutil.NewEd25519VerifierFromSpec("keryx-2026-01:" + cryptoutil.EncodeKey(pub))
	if err != nil {
		t.Fatalf("NewEd25519VerifierFromSpec() error = %v", err)
	}

	event, err := commoneventing.NewEvent("com.heliantheons.challenge.email-code.initiated", "ch-100", map[string]string{
		"challenge_id": "ch-100",
	})
	if err != nil {
		t.Fatalf("NewEvent() error = %v", err)
	}
	event.SetSource("aegis")
	body, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("json.Marshal() error = %v", err)
	}

	consumer := &recordingMailEventConsumer{}
	handler := &Handler{
		eventVerifier: verifier,
		mailService:   consumer,
		logger:        slog.New(slog.DiscardHandler),
	}
	router := gin.New()
	eventsGroup := router.Group("/events", commoneventing.VerifyGinMiddleware(handler.eventVerifier, commoneventing.VerifyOptions{}))
	eventsGroup.POST("/mail", handler.ConsumeMailEvent)

	// Signed request passes
	signedReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://chaos.heliantheon-system.svc.cluster.local:18000/events/mail", bytes.NewReader(body))
	signedReq.Header.Set("Content-Type", commoneventing.ContentTypeCloudEvents)
	if err := commoneventing.SignRequest(t.Context(), signer, signedReq, body, time.Now().UTC()); err != nil {
		t.Fatalf("SignRequest() error = %v", err)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, signedReq)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("signed status = %d, want 204, body = %s", rec.Code, rec.Body.String())
	}
	if consumer.event.ID() != event.ID() || consumer.event.Source() != "aegis" {
		t.Fatalf("unexpected received event: id=%q source=%q", consumer.event.ID(), consumer.event.Source())
	}

	// Unsigned request rejected with 401
	unsignedReq := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://chaos.heliantheon-system.svc.cluster.local:18000/events/mail", bytes.NewReader(body))
	unsignedReq.Header.Set("Content-Type", commoneventing.ContentTypeCloudEvents)
	recUnauth := httptest.NewRecorder()
	router.ServeHTTP(recUnauth, unsignedReq)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("unsigned status = %d, want 401", recUnauth.Code)
	}
}
