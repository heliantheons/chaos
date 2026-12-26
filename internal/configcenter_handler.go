package chaos

import (
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	reqr "github.com/heliantheons/aegis-go/guard/requirement"
	"github.com/heliantheons/aegis-go/utilities/relation"
	"github.com/heliantheons/chaos/internal/configcenter"
)

// GetConfigCenterStatus reports whether the r-nacos config center proxy is enabled and reachable.
func (h *Handler) GetConfigCenterStatus(c *gin.Context) {
	if h.configCenter == nil {
		c.JSON(http.StatusOK, configcenter.StatusResult{Enabled: false, Reachable: false})
		return
	}
	c.JSON(http.StatusOK, h.configCenter.Status(c.Request.Context()))
}

// ListNamespaces lists namespaces from r-nacos.
func (h *Handler) ListNamespaces(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	items, err := h.configCenter.ListNamespaces(c.Request.Context())
	if err != nil {
		h.writeConfigCenterError(c, "list namespaces failed", err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"items": items})
}

// CreateNamespace creates a custom namespace in r-nacos.
func (h *Handler) CreateNamespace(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	var req configcenter.CreateNamespaceRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeAPIError(c, http.StatusBadRequest, "请求参数格式错误")
		return
	}
	created, err := h.configCenter.CreateNamespace(c.Request.Context(), req)
	if err != nil {
		h.writeConfigCenterError(c, "create namespace failed", err)
		return
	}
	c.JSON(http.StatusCreated, created)
}

// UpdateNamespace updates a custom namespace display name.
func (h *Handler) UpdateNamespace(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	var req configcenter.UpdateNamespaceRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeAPIError(c, http.StatusBadRequest, "请求参数格式错误")
		return
	}
	if err := h.configCenter.UpdateNamespace(c.Request.Context(), c.Param("id"), req); err != nil {
		h.writeConfigCenterError(c, "update namespace failed", err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// DeleteNamespace deletes an empty custom namespace.
func (h *Handler) DeleteNamespace(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	if err := h.configCenter.DeleteNamespace(c.Request.Context(), c.Param("id")); err != nil {
		h.writeConfigCenterError(c, "delete namespace failed", err)
		return
	}
	c.Status(http.StatusNoContent)
}

// ListConfigs returns a paginated list of configurations.
func (h *Handler) ListConfigs(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	opts, err := configcenter.ParseListConfigsOptions(c.Request.URL.Query())
	if err != nil {
		h.writeConfigCenterError(c, "parse list configs options failed", err)
		return
	}
	result, err := h.configCenter.ListConfigs(c.Request.Context(), opts)
	if err != nil {
		h.writeConfigCenterError(c, "list configs failed", err)
		return
	}
	c.JSON(http.StatusOK, result)
}

// GetConfig returns one configuration including its full content.
func (h *Handler) GetConfig(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	key, err := configcenter.ParseConfigKey(c.Request.URL.Query())
	if err != nil {
		h.writeConfigCenterError(c, "parse config key failed", err)
		return
	}
	detail, err := h.configCenter.GetConfig(c.Request.Context(), key)
	if err != nil {
		h.writeConfigCenterError(c, "get config failed", err)
		return
	}
	c.JSON(http.StatusOK, detail)
}

// UpsertConfig creates or updates a configuration record.
func (h *Handler) UpsertConfig(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	// Guard against oversized JSON bodies before binding (content limit is 1 MiB).
	const maxUpsertBodyBytes = configcenter.MaxContentBytes + (128 << 10)
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxUpsertBodyBytes)
	var req configcenter.UpsertConfigRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeAPIError(c, http.StatusBadRequest, "配置请求格式无效或内容超出限制")
		return
	}
	detail, err := h.configCenter.UpsertConfig(c.Request.Context(), req)
	if err != nil {
		h.writeConfigCenterError(c, "upsert config failed", err)
		return
	}
	c.JSON(http.StatusOK, detail)
}

// DeleteConfig removes a configuration record.
func (h *Handler) DeleteConfig(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	key, err := configcenter.ParseConfigKey(c.Request.URL.Query())
	if err != nil {
		h.writeConfigCenterError(c, "parse delete config key failed", err)
		return
	}
	if err := h.configCenter.DeleteConfig(c.Request.Context(), key); err != nil {
		h.writeConfigCenterError(c, "delete config failed", err)
		return
	}
	c.Status(http.StatusNoContent)
}

// ListConfigHistory returns paginated historical revisions for a configuration key.
func (h *Handler) ListConfigHistory(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	opts, err := configcenter.ParseListHistoryOptions(c.Request.URL.Query())
	if err != nil {
		h.writeConfigCenterError(c, "parse history options failed", err)
		return
	}
	result, err := h.configCenter.ListHistory(c.Request.Context(), opts)
	if err != nil {
		h.writeConfigCenterError(c, "list config history failed", err)
		return
	}
	c.JSON(http.StatusOK, result)
}

// RollbackConfig republishes a historical revision as the active configuration.
func (h *Handler) RollbackConfig(c *gin.Context) {
	if !h.requireConfigCenter(c) {
		return
	}
	var req configcenter.RollbackRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		writeAPIError(c, http.StatusBadRequest, "回滚请求参数格式错误")
		return
	}
	result, err := h.configCenter.RollbackConfig(c.Request.Context(), req)
	if err != nil {
		h.writeConfigCenterError(c, "rollback config failed", err)
		return
	}
	c.JSON(http.StatusOK, result)
}

func (h *Handler) registerConfigCenterRoutes(api *gin.RouterGroup, svc string) {
	configs := api.Group("/configs")
	configs.Use(h.guard.Require(reqr.Relation(relation.Qualify("admin", svc))))
	{
		configs.GET("/status", h.GetConfigCenterStatus)
		configs.GET("/namespaces", h.ListNamespaces)
		configs.POST("/namespaces", h.CreateNamespace)
		configs.PUT("/namespaces/:id", h.UpdateNamespace)
		configs.DELETE("/namespaces/:id", h.DeleteNamespace)

		configs.GET("", h.ListConfigs)
		configs.GET("/detail", h.GetConfig)
		configs.PUT("", h.UpsertConfig)
		configs.DELETE("", h.DeleteConfig)
		configs.GET("/history", h.ListConfigHistory)
		configs.POST("/rollback", h.RollbackConfig)
	}
}

func (h *Handler) requireConfigCenter(c *gin.Context) bool {
	if h.configCenter == nil {
		writeAPIError(c, http.StatusServiceUnavailable, "配置中心尚未启用")
		return false
	}
	return true
}

func (h *Handler) writeConfigCenterError(c *gin.Context, logMsg string, err error) {
	switch {
	case errors.Is(err, configcenter.ErrNotConfigured):
		writeAPIError(c, http.StatusServiceUnavailable, "配置中心尚未启用")
	case errors.Is(err, configcenter.ErrInvalidInput):
		writeAPIError(c, http.StatusBadRequest, stripSentinelPrefix(err, configcenter.ErrInvalidInput))
	case errors.Is(err, configcenter.ErrNotFound):
		writeAPIError(c, http.StatusNotFound, stripSentinelPrefix(err, configcenter.ErrNotFound))
	case errors.Is(err, configcenter.ErrConflict):
		writeAPIError(c, http.StatusConflict, stripSentinelPrefix(err, configcenter.ErrConflict))
	default:
		h.logger.ErrorContext(c.Request.Context(), logMsg, "error", err)
		writeAPIError(c, http.StatusBadGateway, "配置中心上游服务暂时不可用")
	}
}

func writeAPIError(c *gin.Context, status int, message string) {
	c.JSON(status, gin.H{"error": message, "message": message})
}

func stripSentinelPrefix(err, sentinel error) string {
	msg := err.Error()
	prefix := sentinel.Error() + ": "
	if len(msg) > len(prefix) && msg[:len(prefix)] == prefix {
		return msg[len(prefix):]
	}
	return msg
}
