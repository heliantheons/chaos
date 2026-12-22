package configcenter

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // Nacos configuration checksums use MD5 by protocol.
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/heliantheons/aegis-go/guard"
	"github.com/heliantheons/common/metric"
)

const (
	consoleAPIPrefix = "/rnacos/api/console/v2"
	maxResponseBytes = 8 << 20
	historyScanLimit = 100
)

// Service proxies authenticated administrative operations to the cluster-internal
// r-nacos Console v2 API.
type Service struct {
	endpoint *url.URL
	username string
	password string
	client   *http.Client
	logger   *slog.Logger
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec

	tokenMu  sync.Mutex
	token    string
	tokenGen uint64
}

// New creates a config center service backed by r-nacos Console v2.
func New(cfg Config, logger *slog.Logger, metrics *metric.Registry) (*Service, error) {
	parsed, err := url.Parse(strings.TrimRight(strings.TrimSpace(cfg.Endpoint), "/"))
	if err != nil {
		return nil, fmt.Errorf("parse r-nacos endpoint: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("r-nacos endpoint must use http or https")
	}
	if parsed.Host == "" || metrics == nil {
		return nil, fmt.Errorf("r-nacos endpoint and metrics are required")
	}
	username := strings.TrimSpace(cfg.Username)
	if username == "" || cfg.Password == "" {
		return nil, fmt.Errorf("r-nacos credentials are required")
	}
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}

	requests, err := metrics.NewCounterVec(
		"config_center_requests_total",
		"Number of proxied r-nacos config center operations.",
		"operation",
		"result",
	)
	if err != nil {
		return nil, err
	}
	duration, err := metrics.NewHistogramVec(
		"config_center_request_duration_seconds",
		"Duration of proxied r-nacos config center operations.",
		[]float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5},
		"operation",
	)
	if err != nil {
		return nil, err
	}

	return &Service{
		endpoint: parsed,
		username: username,
		password: cfg.Password,
		client:   &http.Client{Timeout: timeout},
		logger:   logger,
		requests: requests,
		duration: duration,
	}, nil
}

// Status checks whether r-nacos is reachable through the authenticated Console v2 API.
func (s *Service) Status(ctx context.Context) StatusResult {
	_, err := s.ListNamespaces(ctx)
	return StatusResult{
		Enabled:   true,
		Reachable: err == nil,
	}
}

// ListNamespaces returns all namespaces managed by r-nacos.
func (s *Service) ListNamespaces(ctx context.Context) ([]Namespace, error) {
	started := time.Now()
	var raw []rnacosNamespaceInfo
	err := s.callJSON(ctx, http.MethodGet, "/namespaces/list", nil, nil, &raw)
	s.observe("namespaces.list", started, err)
	if err != nil {
		return nil, err
	}

	items := make([]Namespace, 0, len(raw))
	for _, entry := range raw {
		if entry.NamespaceID == systemNamespaceID {
			continue
		}
		builtin := entry.NamespaceID == "" || entry.Type == "0"
		name := entry.NamespaceName
		if name == "" && builtin {
			name = publicNamespaceName
		}
		items = append(items, Namespace{
			ID:      entry.NamespaceID,
			Name:    name,
			Type:    entry.Type,
			Builtin: builtin,
		})
	}
	return items, nil
}

// CreateNamespace creates a new custom namespace in r-nacos.
func (s *Service) CreateNamespace(ctx context.Context, req CreateNamespaceRequest) (Namespace, error) {
	name, err := validateNamespaceName(req.Name)
	if err != nil {
		return Namespace{}, err
	}
	nsID := strings.TrimSpace(req.ID)
	if nsID == "" {
		nsID, err = newUUIDv4()
		if err != nil {
			return Namespace{}, err
		}
	} else {
		nsID, err = validateMutableNamespaceID(nsID)
		if err != nil {
			return Namespace{}, err
		}
	}

	started := time.Now()
	payload := rnacosNamespaceInfo{
		NamespaceID:   nsID,
		NamespaceName: name,
	}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/namespaces/add", nil, payload, &ok)
	s.observe("namespaces.create", started, err)
	if err != nil {
		return Namespace{}, mapNamespaceError(err)
	}

	s.audit(ctx, "namespace.create",
		"namespace_id", nsID,
		"namespace_name", name,
	)
	return Namespace{
		ID:      nsID,
		Name:    name,
		Type:    "2",
		Builtin: false,
	}, nil
}

// UpdateNamespace renames an existing custom namespace.
func (s *Service) UpdateNamespace(ctx context.Context, id string, req UpdateNamespaceRequest) error {
	nsID, err := validateMutableNamespaceID(id)
	if err != nil {
		return err
	}
	name, err := validateNamespaceName(req.Name)
	if err != nil {
		return err
	}

	started := time.Now()
	payload := rnacosNamespaceInfo{
		NamespaceID:   nsID,
		NamespaceName: name,
	}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/namespaces/update", nil, payload, &ok)
	s.observe("namespaces.update", started, err)
	if err != nil {
		return mapNamespaceError(err)
	}

	s.audit(ctx, "namespace.update",
		"namespace_id", nsID,
		"namespace_name", name,
	)
	return nil
}

// DeleteNamespace deletes an empty custom namespace.
func (s *Service) DeleteNamespace(ctx context.Context, id string) error {
	nsID, err := validateMutableNamespaceID(id)
	if err != nil {
		return err
	}

	started := time.Now()
	payload := rnacosNamespaceInfo{NamespaceID: nsID}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/namespaces/remove", nil, payload, &ok)
	s.observe("namespaces.delete", started, err)
	if err != nil {
		return mapNamespaceError(err)
	}

	s.audit(ctx, "namespace.delete", "namespace_id", nsID)
	return nil
}

// ListConfigs returns a paginated list of configurations matching the given filters.
func (s *Service) ListConfigs(ctx context.Context, opts ListConfigsOptions) (ListConfigsResult, error) {
	if opts.Page < 1 {
		opts.Page = 1
	}
	if opts.PageSize < 1 || opts.PageSize > MaxPageSize {
		opts.PageSize = DefaultPageSize
	}

	query := url.Values{}
	query.Set("tenant", NormalizeNamespaceID(opts.NamespaceID))
	query.Set("pageNo", strconv.Itoa(opts.Page))
	query.Set("pageSize", strconv.Itoa(opts.PageSize))
	if opts.Group != "" {
		query.Set("groupParam", opts.Group)
	}
	if opts.DataID != "" {
		query.Set("dataParam", opts.DataID)
	}

	started := time.Now()
	var page rnacosPageResult[rnacosConfigInfoDTO]
	err := s.callJSON(ctx, http.MethodGet, "/config/list", query, nil, &page)
	s.observe("configs.list", started, err)
	if err != nil {
		return ListConfigsResult{}, err
	}

	items := make([]ConfigSummary, 0, len(page.List))
	for _, entry := range page.List {
		items = append(items, ConfigSummary{
			NamespaceID: NormalizeNamespaceID(entry.Tenant),
			Group:       entry.Group,
			DataID:      entry.DataID,
			MD5:         entry.MD5,
			Desc:        entry.Desc,
			ContentSize: len(entry.Content),
		})
	}
	return ListConfigsResult{
		Items:    items,
		Total:    page.TotalCount,
		Page:     opts.Page,
		PageSize: opts.PageSize,
	}, nil
}

// GetConfig returns the complete configuration detail for one key.
func (s *Service) GetConfig(ctx context.Context, key ConfigKey) (ConfigDetail, error) {
	validated, err := validateConfigKey(key.NamespaceID, key.Group, key.DataID)
	if err != nil {
		return ConfigDetail{}, err
	}

	query := url.Values{}
	query.Set("tenant", validated.NamespaceID)
	query.Set("group", validated.Group)
	query.Set("dataId", validated.DataID)

	started := time.Now()
	var info rnacosConfigInfo
	err = s.callJSON(ctx, http.MethodGet, "/config/info", query, nil, &info)
	s.observe("configs.get", started, err)
	if err != nil {
		// r-nacos v0.8.9 returns SYSTEM_ERROR with empty message when a key does not exist.
		var apiErr *rnacosAPIError
		if errors.As(err, &apiErr) && apiErr.Code == "SYSTEM_ERROR" && apiErr.Message == "" {
			return ConfigDetail{}, fmt.Errorf("%w: 配置 %s/%s 不存在", ErrNotFound, validated.Group, validated.DataID)
		}
		return ConfigDetail{}, err
	}

	configType := strings.ToLower(strings.TrimSpace(info.ConfigType))
	if configType == "" {
		configType = "text"
	}
	return ConfigDetail{
		NamespaceID: validated.NamespaceID,
		Group:       validated.Group,
		DataID:      validated.DataID,
		Content:     info.Value,
		MD5:         info.MD5,
		Type:        configType,
		Desc:        info.Desc,
	}, nil
}

// UpsertConfig creates or updates a configuration record in r-nacos.
func (s *Service) UpsertConfig(ctx context.Context, req UpsertConfigRequest) (ConfigDetail, error) {
	key, err := validateConfigKey(req.NamespaceID, req.Group, req.DataID)
	if err != nil {
		return ConfigDetail{}, err
	}
	if len(req.Content) > MaxContentBytes {
		return ConfigDetail{}, fmt.Errorf("%w: 配置内容大小不能超过 1 MiB", ErrInvalidInput)
	}
	configType, err := validateConfigType(req.Type)
	if err != nil {
		return ConfigDetail{}, err
	}
	desc, err := validateDescription(req.Desc)
	if err != nil {
		return ConfigDetail{}, err
	}

	started := time.Now()
	payload := rnacosConfigParams{
		Tenant:     key.NamespaceID,
		Group:      key.Group,
		DataID:     key.DataID,
		Content:    req.Content,
		ConfigType: configType,
		Desc:       desc,
	}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/config/add", nil, payload, &ok)
	s.observe("configs.upsert", started, err)
	if err != nil {
		return ConfigDetail{}, err
	}

	digest := contentMD5(req.Content)
	s.audit(ctx, "config.upsert",
		"namespace_id", key.NamespaceID,
		"group", key.Group,
		"data_id", key.DataID,
		"config_type", configType,
		"content_bytes", len(req.Content),
		"content_md5", digest,
	)

	return ConfigDetail{
		NamespaceID: key.NamespaceID,
		Group:       key.Group,
		DataID:      key.DataID,
		Content:     req.Content,
		MD5:         digest,
		Type:        configType,
		Desc:        desc,
	}, nil
}

// DeleteConfig deletes a configuration record from r-nacos.
func (s *Service) DeleteConfig(ctx context.Context, key ConfigKey) error {
	validated, err := validateConfigKey(key.NamespaceID, key.Group, key.DataID)
	if err != nil {
		return err
	}

	started := time.Now()
	payload := rnacosConfigParams{
		Tenant: validated.NamespaceID,
		Group:  validated.Group,
		DataID: validated.DataID,
	}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/config/remove", nil, payload, &ok)
	s.observe("configs.delete", started, err)
	if err != nil {
		return err
	}

	s.audit(ctx, "config.delete",
		"namespace_id", validated.NamespaceID,
		"group", validated.Group,
		"data_id", validated.DataID,
	)
	return nil
}

// ListHistory returns paginated historical revisions for a configuration key.
func (s *Service) ListHistory(ctx context.Context, opts ListHistoryOptions) (ListHistoryResult, error) {
	key, err := validateConfigKey(opts.NamespaceID, opts.Group, opts.DataID)
	if err != nil {
		return ListHistoryResult{}, err
	}
	if opts.Page < 1 {
		opts.Page = 1
	}
	if opts.PageSize < 1 || opts.PageSize > MaxPageSize {
		opts.PageSize = DefaultPageSize
	}

	query := url.Values{}
	query.Set("tenant", key.NamespaceID)
	query.Set("group", key.Group)
	query.Set("dataId", key.DataID)
	query.Set("pageNo", strconv.Itoa(opts.Page))
	query.Set("pageSize", strconv.Itoa(opts.PageSize))

	started := time.Now()
	var page rnacosPageResult[rnacosConfigHistoryDTO]
	err = s.callJSON(ctx, http.MethodGet, "/config/history", query, nil, &page)
	s.observe("configs.history", started, err)
	if err != nil {
		return ListHistoryResult{}, err
	}

	items := make([]HistoryItem, 0, len(page.List))
	for _, entry := range page.List {
		modifiedAt := ""
		if entry.ModifiedTime > 0 {
			modifiedAt = time.UnixMilli(entry.ModifiedTime).UTC().Format(time.RFC3339)
		}
		items = append(items, HistoryItem{
			ID:           entry.ID,
			NamespaceID:  NormalizeNamespaceID(entry.Tenant),
			Group:        entry.Group,
			DataID:       entry.DataID,
			Content:      entry.Content,
			ModifiedTime: entry.ModifiedTime,
			ModifiedAt:   modifiedAt,
			OpUser:       entry.OpUser,
		})
	}
	return ListHistoryResult{
		Items:    items,
		Total:    page.TotalCount,
		Page:     opts.Page,
		PageSize: opts.PageSize,
	}, nil
}

// RollbackConfig republishes a verified historical revision as the live configuration value.
func (s *Service) RollbackConfig(ctx context.Context, req RollbackRequest) (RollbackResult, error) {
	key, err := validateConfigKey(req.NamespaceID, req.Group, req.DataID)
	if err != nil {
		return RollbackResult{}, err
	}
	if req.HistoryID <= 0 {
		return RollbackResult{}, fmt.Errorf("%w: history_id 必须大于 0", ErrInvalidInput)
	}

	target, err := s.findHistoryRevision(ctx, key, req.HistoryID)
	if err != nil {
		return RollbackResult{}, err
	}

	configType := "text"
	desc := ""
	if current, getErr := s.GetConfig(ctx, key); getErr == nil {
		configType = current.Type
		desc = current.Desc
	} else if !errors.Is(getErr, ErrNotFound) {
		return RollbackResult{}, getErr
	}

	started := time.Now()
	payload := rnacosConfigParams{
		Tenant:     key.NamespaceID,
		Group:      key.Group,
		DataID:     key.DataID,
		Content:    target.Content,
		ConfigType: configType,
		Desc:       desc,
	}
	var ok bool
	err = s.callJSON(ctx, http.MethodPost, "/config/add", nil, payload, &ok)
	s.observe("configs.rollback", started, err)
	if err != nil {
		return RollbackResult{}, err
	}

	digest := contentMD5(target.Content)
	s.audit(ctx, "config.rollback",
		"namespace_id", key.NamespaceID,
		"group", key.Group,
		"data_id", key.DataID,
		"history_id", req.HistoryID,
		"content_md5", digest,
	)

	return RollbackResult{
		NamespaceID: key.NamespaceID,
		Group:       key.Group,
		DataID:      key.DataID,
		HistoryID:   req.HistoryID,
		MD5:         digest,
		Type:        configType,
		Desc:        desc,
	}, nil
}

func (s *Service) findHistoryRevision(ctx context.Context, key ConfigKey, historyID int64) (HistoryItem, error) {
	for page := 1; page <= 10; page++ {
		res, err := s.ListHistory(ctx, ListHistoryOptions{
			NamespaceID: key.NamespaceID,
			Group:       key.Group,
			DataID:      key.DataID,
			Page:        page,
			PageSize:    historyScanLimit,
		})
		if err != nil {
			return HistoryItem{}, err
		}
		for _, item := range res.Items {
			if item.ID == historyID {
				return item, nil
			}
		}
		if page*historyScanLimit >= res.Total || len(res.Items) == 0 {
			break
		}
	}
	return HistoryItem{}, fmt.Errorf("%w: 历史版本 %d 不存在", ErrNotFound, historyID)
}

func (s *Service) callJSON(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	var encodedBody []byte
	if body != nil {
		var err error
		encodedBody, err = json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode r-nacos request: %w", err)
		}
	}

	token, gen, err := s.getToken(ctx)
	if err != nil {
		return err
	}

	expired, err := s.executeOnce(ctx, method, path, query, encodedBody, token, out)
	if !expired {
		return err
	}

	token, err = s.refreshToken(ctx, gen)
	if err != nil {
		return err
	}
	_, err = s.executeOnce(ctx, method, path, query, encodedBody, token, out)
	return err
}

func (s *Service) executeOnce(
	ctx context.Context,
	method string,
	path string,
	query url.Values,
	encodedBody []byte,
	token string,
	out any,
) (bool, error) {
	target := s.buildURL(path, query)
	var bodyReader io.Reader
	if encodedBody != nil {
		bodyReader = bytes.NewReader(encodedBody)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, bodyReader)
	if err != nil {
		return false, fmt.Errorf("create r-nacos request: %w", err)
	}
	req.Header.Set("Token", token)
	if encodedBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := s.client.Do(req)
	if err != nil {
		return false, fmt.Errorf("%w: 请求 r-nacos 失败: %w", ErrUpstream, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.Header.Get("No-Login") == "1" {
		return true, fmt.Errorf("%w: r-nacos 会话已失效", ErrUpstream)
	}
	if resp.Header.Get("No-Permission") == "1" {
		return false, fmt.Errorf("%w: r-nacos 服务账号权限不足", ErrUpstream)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("%w: r-nacos 返回状态码 %d", ErrUpstream, resp.StatusCode)
	}

	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return false, fmt.Errorf("%w: 读取 r-nacos 响应失败: %w", ErrUpstream, err)
	}
	return decodeAPIResult(rawBody, out)
}

func (s *Service) getToken(ctx context.Context) (string, uint64, error) {
	s.tokenMu.Lock()
	defer s.tokenMu.Unlock()
	if s.token != "" {
		return s.token, s.tokenGen, nil
	}
	token, err := s.loginLocked(ctx)
	if err != nil {
		return "", 0, err
	}
	return token, s.tokenGen, nil
}

func (s *Service) refreshToken(ctx context.Context, failedGen uint64) (string, error) {
	s.tokenMu.Lock()
	defer s.tokenMu.Unlock()
	if s.token != "" && s.tokenGen != failedGen {
		return s.token, nil
	}
	s.token = ""
	return s.loginLocked(ctx)
}

func (s *Service) loginLocked(ctx context.Context) (string, error) {
	form := url.Values{}
	form.Set("username", s.username)
	// r-nacos Console login decodes password via standard Base64 when no captcha_token cookie is present.
	form.Set("password", base64.StdEncoding.EncodeToString([]byte(s.password)))

	target := s.buildURL("/login/login", nil)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("create r-nacos login request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := s.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("%w: 登录 r-nacos 失败: %w", ErrUpstream, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("%w: r-nacos 登录返回状态码 %d", ErrUpstream, resp.StatusCode)
	}
	rawBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return "", fmt.Errorf("%w: 读取 r-nacos 登录响应失败: %w", ErrUpstream, err)
	}

	var envelope rnacosAPIResult
	if err := json.Unmarshal(rawBody, &envelope); err != nil {
		return "", fmt.Errorf("%w: 解析 r-nacos 登录响应失败: %w", ErrUpstream, err)
	}
	if !envelope.Success {
		return "", fmt.Errorf("%w: r-nacos 服务账号登录失败 (%s)", ErrUpstream, envelope.Code)
	}
	var payload rnacosLoginToken
	if err := json.Unmarshal(envelope.Data, &payload); err != nil || payload.Token == "" {
		return "", fmt.Errorf("%w: r-nacos 登录响应缺少会话令牌", ErrUpstream)
	}

	s.token = payload.Token
	s.tokenGen++
	return s.token, nil
}

func (s *Service) buildURL(path string, query url.Values) string {
	ref := &url.URL{Path: consoleAPIPrefix + path}
	if len(query) > 0 {
		ref.RawQuery = query.Encode()
	}
	return s.endpoint.ResolveReference(ref).String()
}

func (s *Service) observe(operation string, started time.Time, err error) {
	s.duration.WithLabelValues(operation).Observe(time.Since(started).Seconds())
	if err != nil {
		s.requests.WithLabelValues(operation, "error").Inc()
		return
	}
	s.requests.WithLabelValues(operation, "success").Inc()
}

func (s *Service) audit(ctx context.Context, action string, attrs ...any) {
	fields := make([]any, 0, len(attrs)+4)
	fields = append(fields, "action", action, "actor_open_id", guard.OpenID(ctx))
	fields = append(fields, attrs...)
	s.logger.InfoContext(ctx, "config center audit", fields...)
}

func decodeAPIResult(rawBody []byte, out any) (bool, error) {
	var envelope rnacosAPIResult
	if err := json.Unmarshal(rawBody, &envelope); err != nil {
		return false, fmt.Errorf("%w: 解析 r-nacos 响应失败: %w", ErrUpstream, err)
	}
	if !envelope.Success {
		if envelope.Code == "NO_LOGIN" {
			return true, fmt.Errorf("%w: r-nacos 会话已失效", ErrUpstream)
		}
		return false, &rnacosAPIError{
			Code:    envelope.Code,
			Message: envelope.Message,
		}
	}
	if out != nil && len(envelope.Data) > 0 && string(envelope.Data) != "null" {
		if err := json.Unmarshal(envelope.Data, out); err != nil {
			return false, fmt.Errorf("%w: 解析 r-nacos 数据载荷失败: %w", ErrUpstream, err)
		}
	}
	return false, nil
}

func contentMD5(content string) string {
	sum := md5.Sum([]byte(content)) //nolint:gosec // Nacos configuration checksums use MD5 by protocol.
	return hex.EncodeToString(sum[:])
}

func mapNamespaceError(err error) error {
	var apiErr *rnacosAPIError
	if !errors.As(err, &apiErr) {
		return err
	}
	msg := strings.ToLower(apiErr.Message)
	switch {
	case strings.Contains(msg, "exist"):
		return fmt.Errorf("%w: 命名空间已存在或无法重复创建", ErrConflict)
	case strings.Contains(msg, "not exist") || strings.Contains(msg, "not found"):
		return fmt.Errorf("%w: 命名空间不存在", ErrNotFound)
	case strings.Contains(msg, "can't be deleted") || strings.Contains(msg, "data exists"):
		return fmt.Errorf("%w: 命名空间下仍存在配置或服务，无法删除", ErrConflict)
	default:
		return err
	}
}

type rnacosAPIError struct {
	Code    string
	Message string
}

func (e *rnacosAPIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Code
}

type rnacosAPIResult struct {
	Success bool            `json:"success"`
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data"`
}

type rnacosLoginToken struct {
	Token string `json:"token"`
}

type rnacosNamespaceInfo struct {
	NamespaceID   string `json:"namespaceId"`
	NamespaceName string `json:"namespaceName"`
	Type          string `json:"type,omitempty"`
}

type rnacosPageResult[T any] struct {
	TotalCount int `json:"totalCount"`
	List       []T `json:"list"`
}

type rnacosConfigInfoDTO struct {
	Tenant  string `json:"tenant"`
	Group   string `json:"group"`
	DataID  string `json:"dataId"`
	Content string `json:"content"`
	MD5     string `json:"md5"`
	Desc    string `json:"desc"`
}

type rnacosConfigInfo struct {
	Value      string `json:"value"`
	MD5        string `json:"md5"`
	ConfigType string `json:"configType"`
	Desc       string `json:"desc"`
}

type rnacosConfigParams struct {
	Tenant     string `json:"tenant"`
	Group      string `json:"group"`
	DataID     string `json:"dataId"`
	Content    string `json:"content,omitempty"`
	ConfigType string `json:"configType,omitempty"`
	Desc       string `json:"desc,omitempty"`
}

type rnacosConfigHistoryDTO struct {
	ID           int64  `json:"id"`
	Tenant       string `json:"tenant"`
	Group        string `json:"group"`
	DataID       string `json:"dataId"`
	Content      string `json:"content"`
	ModifiedTime int64  `json:"modifiedTime"`
	OpUser       string `json:"opUser"`
}
