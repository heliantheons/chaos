// Package configcenter wraps the cluster-internal r-nacos Console v2 API behind Chaos authentication.
package configcenter

import (
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	// DefaultGroup is the Nacos default configuration group.
	DefaultGroup = "DEFAULT_GROUP"
	// DefaultPageSize is the default number of items returned per page.
	DefaultPageSize = 20
	// MaxPageSize bounds paginated queries against r-nacos.
	MaxPageSize = 100
	// MaxContentBytes bounds a single configuration payload (1 MiB).
	MaxContentBytes = 1 << 20
	// MaxDescriptionRunes bounds configuration descriptions.
	MaxDescriptionRunes = 512

	publicNamespaceName = "public"
	systemNamespaceID   = "__INNER_SYSTEM__"
)

var (
	// ErrNotConfigured indicates that the r-nacos backend is not enabled in Chaos config.
	ErrNotConfigured = errors.New("config center is not configured")
	// ErrInvalidInput indicates a malformed request parameter or payload.
	ErrInvalidInput = errors.New("invalid config center input")
	// ErrNotFound indicates the requested configuration or history revision does not exist.
	ErrNotFound = errors.New("config center resource not found")
	// ErrConflict indicates a state conflict (such as duplicate or non-empty namespace).
	ErrConflict = errors.New("config center resource conflict")
	// ErrUpstream indicates an upstream r-nacos failure or unexpected protocol error.
	ErrUpstream = errors.New("config center upstream error")

	namespaceIDPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,64}$`)
	configKeyPattern   = regexp.MustCompile(`^[a-zA-Z0-9._:/-]{1,128}$`)
	allowedConfigTypes = []string{"text", "json", "yaml", "toml", "xml", "html", "properties"}
)

// Config configures the r-nacos Console v2 client.
type Config struct {
	Endpoint string
	Username string
	Password string
	Timeout  time.Duration
}

// StatusResult reports whether the config center proxy is configured and reachable.
type StatusResult struct {
	Enabled   bool `json:"enabled"`
	Reachable bool `json:"reachable"`
}

// Namespace represents a normalized r-nacos namespace.
type Namespace struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Type    string `json:"type"`
	Builtin bool   `json:"builtin"`
}

// CreateNamespaceRequest creates a new custom namespace.
type CreateNamespaceRequest struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// UpdateNamespaceRequest renames an existing custom namespace.
type UpdateNamespaceRequest struct {
	Name string `json:"name"`
}

// ListConfigsOptions filters and paginates configuration summaries.
type ListConfigsOptions struct {
	NamespaceID string
	Group       string
	DataID      string
	Page        int
	PageSize    int
}

// ConfigSummary represents a configuration entry in list views.
type ConfigSummary struct {
	NamespaceID string `json:"namespace_id"`
	Group       string `json:"group"`
	DataID      string `json:"data_id"`
	MD5         string `json:"md5"`
	Desc        string `json:"desc"`
	ContentSize int    `json:"content_size"`
}

// ListConfigsResult wraps a paginated list of configurations.
type ListConfigsResult struct {
	Items    []ConfigSummary `json:"items"`
	Total    int             `json:"total"`
	Page     int             `json:"page"`
	PageSize int             `json:"page_size"`
}

// ConfigDetail represents a complete configuration record including its content.
type ConfigDetail struct {
	NamespaceID string `json:"namespace_id"`
	Group       string `json:"group"`
	DataID      string `json:"data_id"`
	Content     string `json:"content"`
	MD5         string `json:"md5"`
	Type        string `json:"type"`
	Desc        string `json:"desc"`
}

// UpsertConfigRequest creates or updates a configuration record.
type UpsertConfigRequest struct {
	NamespaceID string `json:"namespace_id"`
	Group       string `json:"group"`
	DataID      string `json:"data_id"`
	Content     string `json:"content"`
	Type        string `json:"type"`
	Desc        string `json:"desc"`
}

// ConfigKey uniquely identifies a configuration record.
type ConfigKey struct {
	NamespaceID string
	Group       string
	DataID      string
}

// ListHistoryOptions paginates revision history for one configuration key.
type ListHistoryOptions struct {
	NamespaceID string
	Group       string
	DataID      string
	Page        int
	PageSize    int
}

// HistoryItem represents one historical revision of a configuration record.
type HistoryItem struct {
	ID           int64  `json:"id"`
	NamespaceID  string `json:"namespace_id"`
	Group        string `json:"group"`
	DataID       string `json:"data_id"`
	Content      string `json:"content"`
	ModifiedTime int64  `json:"modified_time"`
	ModifiedAt   string `json:"modified_at,omitempty"`
	OpUser       string `json:"op_user"`
}

// ListHistoryResult wraps a paginated list of historical revisions.
type ListHistoryResult struct {
	Items    []HistoryItem `json:"items"`
	Total    int           `json:"total"`
	Page     int           `json:"page"`
	PageSize int           `json:"page_size"`
}

// RollbackRequest republishes a selected historical revision as the live value.
type RollbackRequest struct {
	NamespaceID string `json:"namespace_id"`
	Group       string `json:"group"`
	DataID      string `json:"data_id"`
	HistoryID   int64  `json:"history_id"`
}

// RollbackResult summarizes the result of a rollback operation.
type RollbackResult struct {
	NamespaceID string `json:"namespace_id"`
	Group       string `json:"group"`
	DataID      string `json:"data_id"`
	HistoryID   int64  `json:"history_id"`
	MD5         string `json:"md5"`
	Type        string `json:"type"`
	Desc        string `json:"desc"`
}

// NormalizeNamespaceID maps "public" and empty values to r-nacos's canonical default tenant "".
func NormalizeNamespaceID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == publicNamespaceName {
		return ""
	}
	return trimmed
}

// ParseListConfigsOptions parses and validates HTTP query parameters for listing configs.
func ParseListConfigsOptions(values url.Values) (ListConfigsOptions, error) {
	nsID, err := validateOptionalNamespaceID(values.Get("namespace_id"))
	if err != nil {
		return ListConfigsOptions{}, err
	}
	group := strings.TrimSpace(values.Get("group"))
	if err := validateSearchFilter("group", group); err != nil {
		return ListConfigsOptions{}, err
	}
	dataID := strings.TrimSpace(values.Get("data_id"))
	if err := validateSearchFilter("data_id", dataID); err != nil {
		return ListConfigsOptions{}, err
	}
	page, pageSize, err := parsePagination(values)
	if err != nil {
		return ListConfigsOptions{}, err
	}
	return ListConfigsOptions{
		NamespaceID: nsID,
		Group:       group,
		DataID:      dataID,
		Page:        page,
		PageSize:    pageSize,
	}, nil
}

// ParseConfigKey parses and validates the namespace_id, group, and data_id query parameters.
func ParseConfigKey(values url.Values) (ConfigKey, error) {
	return validateConfigKey(values.Get("namespace_id"), values.Get("group"), values.Get("data_id"))
}

// ParseListHistoryOptions parses and validates query parameters for configuration history.
func ParseListHistoryOptions(values url.Values) (ListHistoryOptions, error) {
	key, err := ParseConfigKey(values)
	if err != nil {
		return ListHistoryOptions{}, err
	}
	page, pageSize, err := parsePagination(values)
	if err != nil {
		return ListHistoryOptions{}, err
	}
	return ListHistoryOptions{
		NamespaceID: key.NamespaceID,
		Group:       key.Group,
		DataID:      key.DataID,
		Page:        page,
		PageSize:    pageSize,
	}, nil
}

func validateOptionalNamespaceID(raw string) (string, error) {
	nsID := NormalizeNamespaceID(raw)
	if nsID == "" {
		return "", nil
	}
	if nsID == systemNamespaceID {
		return "", fmt.Errorf("%w: 系统保留命名空间不可访问", ErrInvalidInput)
	}
	if !namespaceIDPattern.MatchString(nsID) {
		return "", fmt.Errorf("%w: 命名空间 ID 格式无效", ErrInvalidInput)
	}
	return nsID, nil
}

func validateMutableNamespaceID(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == publicNamespaceName || trimmed == systemNamespaceID {
		return "", fmt.Errorf("%w: 默认或系统命名空间不可修改或删除", ErrInvalidInput)
	}
	if !namespaceIDPattern.MatchString(trimmed) {
		return "", fmt.Errorf("%w: 命名空间 ID 仅支持字母、数字、点、下划线和短横线（最长 64 位）", ErrInvalidInput)
	}
	return trimmed, nil
}

func validateNamespaceName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" {
		return "", fmt.Errorf("%w: 命名空间名称不能为空", ErrInvalidInput)
	}
	if len([]rune(name)) > 128 || strings.ContainsAny(name, "\r\n\x00") {
		return "", fmt.Errorf("%w: 命名空间名称长度或字符无效", ErrInvalidInput)
	}
	return name, nil
}

func validateConfigKey(namespaceID, group, dataID string) (ConfigKey, error) {
	nsID, err := validateOptionalNamespaceID(namespaceID)
	if err != nil {
		return ConfigKey{}, err
	}
	grp := strings.TrimSpace(group)
	if grp == "" {
		grp = DefaultGroup
	}
	if !configKeyPattern.MatchString(grp) {
		return ConfigKey{}, fmt.Errorf("%w: Group 仅支持字母、数字及 . _ : / -（最长 128 位）", ErrInvalidInput)
	}
	did := strings.TrimSpace(dataID)
	if did == "" || !configKeyPattern.MatchString(did) {
		return ConfigKey{}, fmt.Errorf("%w: Data ID 不能为空，且仅支持字母、数字及 . _ : / -（最长 128 位）", ErrInvalidInput)
	}
	return ConfigKey{
		NamespaceID: nsID,
		Group:       grp,
		DataID:      did,
	}, nil
}

func validateConfigType(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "" {
		return "text", nil
	}
	if normalized == "yml" {
		normalized = "yaml"
	}
	if !slices.Contains(allowedConfigTypes, normalized) {
		return "", fmt.Errorf("%w: 不支持的配置格式 %q", ErrInvalidInput, raw)
	}
	return normalized, nil
}

func validateDescription(raw string) (string, error) {
	desc := strings.TrimSpace(raw)
	if len([]rune(desc)) > MaxDescriptionRunes || strings.ContainsAny(desc, "\x00") {
		return "", fmt.Errorf("%w: 配置说明不能超过 %d 个字符", ErrInvalidInput, MaxDescriptionRunes)
	}
	return desc, nil
}

func validateSearchFilter(field, value string) error {
	if value == "" {
		return nil
	}
	if len(value) > 128 || strings.ContainsAny(value, "\r\n\x00") {
		return fmt.Errorf("%w: 筛选参数 %s 无效", ErrInvalidInput, field)
	}
	return nil
}

func parsePagination(values url.Values) (int, int, error) {
	page := 1
	if raw := strings.TrimSpace(values.Get("page")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > 10000 {
			return 0, 0, fmt.Errorf("%w: page 必须是 1 到 10000 之间的整数", ErrInvalidInput)
		}
		page = parsed
	}
	pageSize := DefaultPageSize
	if raw := strings.TrimSpace(values.Get("page_size")); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > MaxPageSize {
			return 0, 0, fmt.Errorf("%w: page_size 必须是 1 到 %d 之间的整数", ErrInvalidInput, MaxPageSize)
		}
		pageSize = parsed
	}
	return page, pageSize, nil
}

func newUUIDv4() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("generate namespace uuid: %w", err)
	}
	buf[6] = (buf[6] & 0x0f) | 0x40
	buf[8] = (buf[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		buf[0:4], buf[4:6], buf[6:8], buf[8:10], buf[10:16]), nil
}
