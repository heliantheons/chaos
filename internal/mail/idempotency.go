package mail

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/heliantheons/chaos/internal/models"
)

const (
	idempotencyLease = time.Minute
	statusPending    = "pending"
	statusRetryable  = "retryable"
	statusDelivered  = "accepted"
)

var (
	// ErrDeliveryInProgress 同一事件的投递正在另一 worker 中执行
	ErrDeliveryInProgress = errors.New("mail delivery is already in progress")
)

type deliveryClaim struct {
	AlreadyDelivered bool
}

type idempotencyStore interface {
	Claim(ctx context.Context, eventID, challengeID string, eventTime, expiresAt time.Time) (deliveryClaim, error)
	MarkDelivered(ctx context.Context, eventID string) error
	MarkRetryable(ctx context.Context, eventID string) error
}

// GORMIdempotencyStore 基于 PostgreSQL t_mail_delivery_request 的消费幂等租约存储。
type GORMIdempotencyStore struct {
	db  *gorm.DB
	now func() time.Time
}

// NewGORMIdempotencyStore 创建基于 GORM 的消费幂等存储。
func NewGORMIdempotencyStore(db *gorm.DB) *GORMIdempotencyStore {
	return &GORMIdempotencyStore{db: db, now: time.Now}
}

// Claim 原子抢占事件投递权：若已投递返回 AlreadyDelivered=true；若正由其他 worker 执行返回 ErrDeliveryInProgress。
func (s *GORMIdempotencyStore) Claim(
	ctx context.Context,
	eventID string,
	challengeID string,
	eventTime time.Time,
	expiresAt time.Time,
) (deliveryClaim, error) {
	if s == nil || s.db == nil {
		return deliveryClaim{}, errors.New("mail idempotency store is unavailable")
	}
	now := s.now().UTC()
	keyHash := hashKey(eventID)
	reqHash := hashKey(challengeID)
	record := models.MailDeliveryRequest{
		IdempotencyKeyHash: keyHash,
		RequestHash:        reqHash,
		DeliveryID:         truncateID(eventID, 36),
		Status:             statusPending,
		EventTime:          eventTime.UTC(),
		ExpiresAt:          expiresAt.UTC(),
		LeaseUntil:         now.Add(idempotencyLease),
	}
	if err := s.db.WithContext(ctx).Create(&record).Error; err == nil {
		return deliveryClaim{AlreadyDelivered: false}, nil
	}

	var existing models.MailDeliveryRequest
	if err := s.db.WithContext(ctx).
		Where("idempotency_key_hash = ?", keyHash).
		First(&existing).Error; err != nil {
		return deliveryClaim{}, fmt.Errorf("load mail idempotency record: %w", err)
	}
	if existing.Status == statusDelivered {
		return deliveryClaim{AlreadyDelivered: true}, nil
	}

	result := s.db.WithContext(ctx).
		Model(&models.MailDeliveryRequest{}).
		Where(
			"idempotency_key_hash = ? AND (status = ? OR (status = ? AND lease_until <= ?))",
			keyHash,
			statusRetryable,
			statusPending,
			now,
		).
		Updates(map[string]any{
			"status":      statusPending,
			"lease_until": now.Add(idempotencyLease),
		})
	if result.Error != nil {
		return deliveryClaim{}, fmt.Errorf("reclaim mail idempotency record: %w", result.Error)
	}
	if result.RowsAffected == 0 {
		return deliveryClaim{}, ErrDeliveryInProgress
	}
	return deliveryClaim{AlreadyDelivered: false}, nil
}

// MarkDelivered 标记该事件已成功发信，后续重复投递直接幂等 ACK。
func (s *GORMIdempotencyStore) MarkDelivered(ctx context.Context, eventID string) error {
	return s.updateStatus(ctx, eventID, statusDelivered)
}

// MarkRetryable 标记本次发信失败且可由 Keryx 重试。
func (s *GORMIdempotencyStore) MarkRetryable(ctx context.Context, eventID string) error {
	return s.updateStatus(ctx, eventID, statusRetryable)
}

func (s *GORMIdempotencyStore) updateStatus(ctx context.Context, eventID, status string) error {
	if s == nil || s.db == nil {
		return errors.New("mail idempotency store is unavailable")
	}
	result := s.db.WithContext(ctx).
		Model(&models.MailDeliveryRequest{}).
		Where("idempotency_key_hash = ?", hashKey(eventID)).
		Updates(map[string]any{"status": status, "lease_until": s.now().UTC()})
	if result.Error != nil {
		return fmt.Errorf("update mail idempotency status: %w", result.Error)
	}
	if result.RowsAffected != 1 {
		return errors.New("mail idempotency record was not updated")
	}
	return nil
}

func hashKey(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:])
}

func truncateID(v string, maxLen int) string {
	if len(v) <= maxLen {
		return v
	}
	return v[:maxLen]
}
