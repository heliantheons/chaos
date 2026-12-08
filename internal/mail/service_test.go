package mail

import (
	"context"
	"crypto/ecdh"
	"crypto/hpke"
	"errors"
	"log/slog"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	cryptoutil "github.com/heliantheons/common/crypto"
	commoneventing "github.com/heliantheons/common/eventing"
	pkgmail "github.com/heliantheons/common/mail"
)

type stubSMTPSender struct {
	sent    []*pkgmail.Message
	sendErr error
}

func (s *stubSMTPSender) Send(_ context.Context, msg *pkgmail.Message) error {
	if s.sendErr != nil {
		return s.sendErr
	}
	s.sent = append(s.sent, msg)
	return nil
}

func (*stubSMTPSender) Verify(context.Context) error { return nil }
func (*stubSMTPSender) Close()                       {}

type stubTemplateRenderer struct {
	lastTemplateID string
	lastData       map[string]any
}

func (r *stubTemplateRenderer) Render(_ context.Context, templateID string, data map[string]any) (string, string, error) {
	r.lastTemplateID = templateID
	r.lastData = data
	code, ok := data["code"].(string)
	if !ok {
		return "", "", errors.New("missing code")
	}
	return "验证码", "<p>" + code + "</p>", nil
}

type memIdempotencyStore struct {
	delivered map[string]bool
}

func newMemIdempotencyStore() *memIdempotencyStore {
	return &memIdempotencyStore{delivered: make(map[string]bool)}
}

func (m *memIdempotencyStore) Claim(_ context.Context, eventID, _ string, _, _ time.Time) (deliveryClaim, error) {
	if m.delivered[eventID] {
		return deliveryClaim{AlreadyDelivered: true}, nil
	}
	return deliveryClaim{AlreadyDelivered: false}, nil
}

func (m *memIdempotencyStore) MarkDelivered(_ context.Context, eventID string) error {
	m.delivered[eventID] = true
	return nil
}

func (*memIdempotencyStore) MarkRetryable(context.Context, string) error { return nil }

func TestHandleEventUnsealsDeliversAndDeduplicates(t *testing.T) {
	kem := hpke.DHKEM(ecdh.X25519())
	pub, priv, err := cryptoutil.GenerateHPKEKeyPair(kem)
	if err != nil {
		t.Fatalf("GenerateHPKEKeyPair() error = %v", err)
	}
	privRaw, err := priv.Bytes()
	if err != nil {
		t.Fatalf("priv.Bytes() error = %v", err)
	}
	sealer, err := cryptoutil.NewHPKESealer("mail-2026-01", pub)
	if err != nil {
		t.Fatalf("NewHPKESealer() error = %v", err)
	}
	opener, err := cryptoutil.NewHPKEOpenerFromSpec(kem, "mail-2026-01:"+cryptoutil.EncodeKey(privRaw))
	if err != nil {
		t.Fatalf("NewHPKEOpenerFromSpec() error = %v", err)
	}

	ev, err := commoneventing.NewEvent("com.heliantheons.challenge.email-code.initiated", "ch-99", nil)
	if err != nil {
		t.Fatalf("NewEvent() error = %v", err)
	}
	ev.SetSource("aegis")
	box, err := commoneventing.SealPayload(t.Context(), sealer, ev, sealedOTPDelivery{
		Code:  "123456",
		Scene: "otp_login",
	})
	if err != nil {
		t.Fatalf("SealPayload() error = %v", err)
	}
	exp := time.Now().UTC().Add(5 * time.Minute)
	if err := ev.SetData(cloudevents.ApplicationJSON, challengeInitiatedData{
		ChallengeID:   "ch-99",
		ClientID:      "atlas",
		Audience:      "chaos",
		Type:          "login",
		ChannelType:   "email-code",
		Channel:       "user@example.com",
		ExpiresAt:     &exp,
		OccurredAt:    time.Now().UTC(),
		SealedPayload: &box,
	}); err != nil {
		t.Fatalf("SetData() error = %v", err)
	}

	smtp := &stubSMTPSender{}
	renderer := &stubTemplateRenderer{}
	store := newMemIdempotencyStore()
	svc := &Service{
		client:          smtp,
		templateService: renderer,
		opener:          opener,
		store:           store,
		logger:          slog.New(slog.DiscardHandler),
		from:            "noreply@example.com",
		fromName:        "Heliantheon",
		eventType:       "com.heliantheons.challenge.email-code.initiated",
		eventSource:     "aegis",
		now:             time.Now,
	}

	// First delivery succeeds.
	if err := svc.HandleEvent(t.Context(), ev); err != nil {
		t.Fatalf("HandleEvent(first) error = %v", err)
	}
	if len(smtp.sent) != 1 {
		t.Fatalf("sent count = %d, want 1", len(smtp.sent))
	}
	if renderer.lastTemplateID != "otp_login" || renderer.lastData["code"] != "123456" {
		t.Fatalf("unexpected render call: template=%q data=%+v", renderer.lastTemplateID, renderer.lastData)
	}

	// Duplicate delivery is idempotently ignored without resending SMTP.
	if err := svc.HandleEvent(t.Context(), ev); err != nil {
		t.Fatalf("HandleEvent(duplicate) error = %v", err)
	}
	if len(smtp.sent) != 1 {
		t.Fatalf("duplicate event triggered extra SMTP send: count = %d", len(smtp.sent))
	}

	// Rejects untrusted source as permanent error.
	badSource := ev.Clone()
	badSource.SetSource("untrusted")
	if err := svc.HandleEvent(t.Context(), badSource); !errors.Is(err, ErrPermanentEvent) {
		t.Fatalf("HandleEvent(untrusted source) err = %v, want ErrPermanentEvent", err)
	}

	// Rejects transplanted sealed payload (mismatched event ID in AAD) as permanent error.
	transplanted := ev.Clone()
	transplanted.SetID("evt-other")
	if err := svc.HandleEvent(t.Context(), transplanted); !errors.Is(err, ErrPermanentEvent) {
		t.Fatalf("HandleEvent(transplanted) err = %v, want ErrPermanentEvent", err)
	}

	// Expired event is dropped without sending SMTP.
	expiredEv, err := commoneventing.NewEvent("com.heliantheons.challenge.email-code.initiated", "ch-expired", nil)
	if err != nil {
		t.Fatalf("NewEvent(expired) error = %v", err)
	}
	expiredEv.SetSource("aegis")
	expBox, err := commoneventing.SealPayload(t.Context(), sealer, expiredEv, sealedOTPDelivery{Code: "999999", Scene: "otp_login"})
	if err != nil {
		t.Fatalf("SealPayload(expired) error = %v", err)
	}
	past := time.Now().UTC().Add(-time.Minute)
	if err := expiredEv.SetData(cloudevents.ApplicationJSON, challengeInitiatedData{
		ChallengeID:   "ch-expired",
		ChannelType:   "email-code",
		Channel:       "user@example.com",
		ExpiresAt:     &past,
		OccurredAt:    past,
		SealedPayload: &expBox,
	}); err != nil {
		t.Fatalf("SetData(expired) error = %v", err)
	}
	if err := svc.HandleEvent(t.Context(), expiredEv); err != nil {
		t.Fatalf("HandleEvent(expired) error = %v", err)
	}
	if len(smtp.sent) != 1 {
		t.Fatalf("expired event sent SMTP: count = %d", len(smtp.sent))
	}
}
