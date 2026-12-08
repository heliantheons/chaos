package mail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	stdmail "net/mail"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"github.com/heliantheons/chaos/config"
	"github.com/heliantheons/chaos/internal/template"
	cryptoutil "github.com/heliantheons/common/crypto"
	commoneventing "github.com/heliantheons/common/eventing"
	pkgmail "github.com/heliantheons/common/mail"
)

// ErrPermanentEvent 表示不可通过重试恢复的永久性事件错误（如格式非法、解封失败）。
var ErrPermanentEvent = errors.New("mail: permanent event error")

type challengeInitiatedData struct {
	ChallengeID   string                `json:"challenge_id"`
	ClientID      string                `json:"client_id"`
	Audience      string                `json:"audience"`
	Type          string                `json:"type,omitempty"`
	ChannelType   string                `json:"channel_type"`
	Channel       string                `json:"channel"`
	ExpiresAt     *time.Time            `json:"expires_at,omitempty"`
	OccurredAt    time.Time             `json:"occurred_at"`
	SealedPayload *cryptoutil.SealedBox `json:"sealed_payload,omitempty"`
}

type sealedOTPDelivery struct {
	Code  string `json:"code"`
	Scene string `json:"scene"`
}

type smtpSender interface {
	Send(ctx context.Context, msg *pkgmail.Message) error
	Verify(ctx context.Context) error
	Close()
}

type templateRenderer interface {
	Render(ctx context.Context, templateID string, data map[string]any) (string, string, error)
}

// Service consumes Keryx-verified email-code Challenge CloudEvents, unseals OTP data, and sends SMTP mail.
type Service struct {
	client          smtpSender
	templateService templateRenderer
	opener          cryptoutil.Opener
	store           idempotencyStore
	logger          *slog.Logger
	from            string
	fromName        string
	eventType       string
	eventSource     string
	now             func() time.Time
}

// NewService creates the Chaos mail consumer service.
func NewService(templateService *template.Service, opener cryptoutil.Opener, store idempotencyStore, eventType, eventSource string, logger *slog.Logger) (*Service, error) {
	if templateService == nil || opener == nil || store == nil || logger == nil {
		return nil, fmt.Errorf("mail: template service, opener, idempotency store, and logger are required")
	}
	if strings.TrimSpace(eventType) == "" || strings.TrimSpace(eventSource) == "" {
		return nil, fmt.Errorf("mail: event type and source are required")
	}
	client, err := pkgmail.NewClient(&pkgmail.ClientConfig{
		Host:     config.GetSMTPHost(),
		Port:     config.GetSMTPPort(),
		Username: config.GetSMTPUsername(),
		Password: config.GetSMTPPassword(),
		UseSSL:   config.GetSMTPPort() == 465,
	})
	if err != nil {
		return nil, fmt.Errorf("create SMTP client: %w", err)
	}

	return &Service{
		client:          client,
		templateService: templateService,
		opener:          opener,
		store:           store,
		logger:          logger,
		from:            config.GetSMTPFrom(),
		fromName:        config.GetSMTPFromName(),
		eventType:       strings.TrimSpace(eventType),
		eventSource:     strings.TrimSpace(eventSource),
		now:             time.Now,
	}, nil
}

// HandleEvent validates, unseals, deduplicates, renders, and delivers one email-code Challenge CloudEvent.
func (s *Service) HandleEvent(ctx context.Context, event cloudevents.Event) error {
	data, secret, err := s.parseAndUnseal(ctx, event)
	if err != nil {
		return err
	}
	now := s.now().UTC()
	if data.ExpiresAt != nil && !now.Before(data.ExpiresAt.UTC()) {
		s.logger.WarnContext(ctx, "challenge mail event expired",
			"event_id", event.ID(),
			"challenge_id", data.ChallengeID,
			"scene", secret.Scene,
		)
		return nil
	}

	eventTime := event.Time().UTC()
	if eventTime.IsZero() {
		eventTime = now
	}
	expiresAt := now.Add(5 * time.Minute)
	if data.ExpiresAt != nil && !data.ExpiresAt.IsZero() {
		expiresAt = data.ExpiresAt.UTC()
	}

	claim, err := s.store.Claim(ctx, event.ID(), data.ChallengeID, eventTime, expiresAt)
	if err != nil {
		return err
	}
	if claim.AlreadyDelivered {
		s.logger.InfoContext(ctx, "duplicate mail event ignored",
			"event_id", event.ID(),
			"challenge_id", data.ChallengeID,
		)
		return nil
	}

	if err := s.deliver(ctx, event.ID(), data, secret); err != nil {
		if markErr := s.store.MarkRetryable(ctx, event.ID()); markErr != nil {
			s.logger.WarnContext(ctx, "mark mail event retryable failed", "event_id", event.ID(), "error", markErr)
		}
		return err
	}
	if err := s.store.MarkDelivered(ctx, event.ID()); err != nil {
		s.logger.WarnContext(ctx, "mark mail event delivered failed", "event_id", event.ID(), "error", err)
	}
	return nil
}

// Verify validates SMTP connectivity without sending mail.
func (s *Service) Verify(ctx context.Context) error { return s.client.Verify(ctx) }

// Close closes the SMTP pool.
func (s *Service) Close() { s.client.Close() }

func (s *Service) parseAndUnseal(ctx context.Context, event cloudevents.Event) (challengeInitiatedData, sealedOTPDelivery, error) {
	if event.SpecVersion() != cloudevents.VersionV1 {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: unsupported CloudEvent specversion %q", ErrPermanentEvent, event.SpecVersion())
	}
	if err := event.Validate(); err != nil {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: invalid CloudEvent: %w", ErrPermanentEvent, err)
	}
	if strings.TrimSpace(event.Type()) != s.eventType || strings.TrimSpace(event.Source()) != s.eventSource {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: unexpected CloudEvent route (source=%q type=%q)", ErrPermanentEvent, event.Source(), event.Type())
	}
	if event.DataContentType() != cloudevents.ApplicationJSON {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: unsupported CloudEvent datacontenttype %q", ErrPermanentEvent, event.DataContentType())
	}

	var data challengeInitiatedData
	if err := event.DataAs(&data); err != nil {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: decode event data: %w", ErrPermanentEvent, err)
	}
	data.ChallengeID = strings.TrimSpace(data.ChallengeID)
	data.Channel = strings.TrimSpace(data.Channel)
	if data.ChallengeID == "" {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: challenge_id is required", ErrPermanentEvent)
	}
	if err := validateRecipientAddress(data.Channel); err != nil {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: %w", ErrPermanentEvent, err)
	}
	if data.SealedPayload == nil {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: sealed_payload is required", ErrPermanentEvent)
	}

	var secret sealedOTPDelivery
	if err := commoneventing.OpenPayload(ctx, s.opener, event, *data.SealedPayload, &secret); err != nil {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: unseal payload: %w", ErrPermanentEvent, err)
	}
	secret.Code = strings.TrimSpace(secret.Code)
	secret.Scene = strings.TrimSpace(secret.Scene)
	if secret.Code == "" {
		return challengeInitiatedData{}, sealedOTPDelivery{}, fmt.Errorf("%w: sealed code is empty", ErrPermanentEvent)
	}
	if secret.Scene == "" {
		secret.Scene = mapChallengeTypeToTemplate(data.Type)
	}
	return data, secret, nil
}

func (s *Service) deliver(ctx context.Context, eventID string, data challengeInitiatedData, secret sealedOTPDelivery) error {
	subject, body, err := s.templateService.Render(ctx, secret.Scene, map[string]any{
		"code": secret.Code,
	})
	if err != nil {
		return fmt.Errorf("render mail template %q: %w", secret.Scene, err)
	}

	from := s.from
	if s.fromName != "" {
		from = fmt.Sprintf("%s <%s>", s.fromName, s.from)
	}
	message := pkgmail.NewMessage().
		SetFrom(from).
		AddTo(data.Channel).
		SetSubject(subject).
		SetHTML(body)

	if err := s.client.Send(ctx, message); err != nil {
		s.logger.ErrorContext(ctx, "mail delivery failed",
			"event_id", eventID,
			"challenge_id", data.ChallengeID,
			"template_id", secret.Scene,
			"error", err,
		)
		return fmt.Errorf("send mail: %w", err)
	}
	s.logger.InfoContext(ctx, "mail delivery completed",
		"event_id", eventID,
		"challenge_id", data.ChallengeID,
		"template_id", secret.Scene,
	)
	return nil
}

func validateRecipientAddress(raw string) error {
	if raw == "" || strings.ContainsAny(raw, "\r\n") {
		return errors.New("invalid recipient email")
	}
	addr, err := stdmail.ParseAddress(raw)
	if err != nil || addr.Address != raw {
		return errors.New("invalid recipient email")
	}
	return nil
}

func mapChallengeTypeToTemplate(typ string) string {
	switch strings.TrimSpace(typ) {
	case "register":
		return "otp_register"
	case "reset_password", "forget_password":
		return "otp_reset_password"
	case "bind_email":
		return "otp_bind_email"
	case "change_email":
		return "otp_change_email"
	case "mfa":
		return "otp_mfa"
	case "verify_identity":
		return "otp_verify_identity"
	case "delete_account":
		return "otp_delete_account"
	default:
		return "otp_login"
	}
}
