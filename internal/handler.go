package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/gin-gonic/gin"

	"github.com/heliantheons/aegis-go/guard"
	reqr "github.com/heliantheons/aegis-go/guard/requirement"
	"github.com/heliantheons/aegis-go/utilities/relation"
	"github.com/heliantheons/chaos/internal/configcenter"
	"github.com/heliantheons/chaos/internal/logquery"
	"github.com/heliantheons/chaos/internal/mail"
	"github.com/heliantheons/chaos/internal/models"
	"github.com/heliantheons/chaos/internal/storage"
	"github.com/heliantheons/chaos/internal/template"
	"github.com/heliantheons/common/crypto/asymmetric"
	commoneventing "github.com/heliantheons/common/eventing"
)

// Handler Chaos API Handler
type Handler struct {
	guard           *guard.Gin
	audience        string
	eventVerifier   asymmetric.Verifier
	mailService     mailEventConsumer
	templateService *template.Service
	storageService  *storage.Service
	logService      *logquery.Service
	configCenter    *configcenter.Service
	logger          *slog.Logger
}

type mailEventConsumer interface {
	HandleEvent(context.Context, cloudevents.Event) error
}

// NewHandler 创建 Handler
func NewHandler(g *guard.Gin, audience string, eventVerifier asymmetric.Verifier, mailSvc *mail.Service, templateSvc *template.Service, storageSvc *storage.Service, logSvc *logquery.Service, configCenterSvc *configcenter.Service, logger *slog.Logger) *Handler {
	return &Handler{
		guard:           g,
		audience:        audience,
		eventVerifier:   eventVerifier,
		mailService:     mailSvc,
		templateService: templateSvc,
		storageService:  storageSvc,
		logService:      logSvc,
		configCenter:    configCenterSvc,
		logger:          logger,
	}
}

// ConsumeMailEvent receives Keryx-signed CloudEvents on POST /events/mail.
func (h *Handler) ConsumeMailEvent(c *gin.Context) {
	const maxCloudEventBytes = 96 * 1024
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxCloudEventBytes)
	event, err := cloudevents.NewEventFromHTTPRequest(c.Request)
	if err != nil {
		h.logger.WarnContext(c.Request.Context(), "reject invalid mail CloudEvent", "error", err)
		c.Status(http.StatusBadRequest)
		return
	}
	if err := h.mailService.HandleEvent(c.Request.Context(), *event); err != nil {
		h.logger.WarnContext(c.Request.Context(), "mail CloudEvent delivery failed",
			"event_id", event.ID(),
			"event_type", event.Type(),
			"source", event.Source(),
			"error", err,
		)
		if errors.Is(err, mail.ErrPermanentEvent) {
			c.Status(http.StatusBadRequest)
			return
		}
		// Keryx retries non-2xx responses with exponential backoff until DLQ.
		c.Status(http.StatusServiceUnavailable)
		return
	}
	c.Status(http.StatusNoContent)
}

// QueryLogs returns a bounded historical log page. The client cannot provide
// raw LogQL; ParseOptions accepts only the supported filters.
func (h *Handler) QueryLogs(c *gin.Context) {
	options, err := logquery.ParseOptions(c.Request.URL.Query(), time.Now().UTC())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	result, err := h.logService.Query(c.Request.Context(), options)
	if err != nil {
		h.logger.ErrorContext(c.Request.Context(), "query application logs failed", "error", err)
		c.JSON(http.StatusBadGateway, gin.H{"error": "日志服务暂时不可用"})
		return
	}
	c.JSON(http.StatusOK, result)
}

// StreamLogs streams normalized log entries as authenticated server-sent
// events. The write deadline is refreshed for every event and heartbeat.
func (h *Handler) StreamLogs(c *gin.Context) {
	options, err := logquery.ParseOptions(c.Request.URL.Query(), time.Now().UTC())
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	options.Direction = "forward"
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-cache, no-transform")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}
	flusher.Flush()

	controller := http.NewResponseController(c.Writer)
	write := func(event string, payload []byte) error {
		if err := controller.SetWriteDeadline(time.Now().Add(15 * time.Second)); err != nil {
			return fmt.Errorf("set log stream write deadline: %w", err)
		}
		if _, err := fmt.Fprintf(c.Writer, "event: %s\ndata: %s\n\n", event, payload); err != nil {
			return err
		}
		flusher.Flush()
		return nil
	}

	err = h.logService.Tail(c.Request.Context(), options, func(entry logquery.Entry) error {
		payload, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		return write("log", payload)
	}, func() error {
		return write("heartbeat", []byte(strconv.Quote(time.Now().UTC().Format(time.RFC3339))))
	})
	if err != nil && !errors.Is(err, context.Canceled) {
		h.logger.WarnContext(c.Request.Context(), "log stream interrupted", "error", err)
		if writeErr := write("error", []byte(`{"error":"日志流已中断"}`)); writeErr != nil {
			h.logger.DebugContext(c.Request.Context(), "write log stream error event failed", "error", writeErr)
		}
	}
}

// CreateTemplate 创建模板 POST /api/templates
func (h *Handler) CreateTemplate(c *gin.Context) {
	var req template.CreateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("参数错误: %v", err)})
		return
	}

	tpl, err := h.templateService.Create(c.Request.Context(), &req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusCreated, tpl)
}

// ListTemplates 列出模板 GET /api/templates
func (h *Handler) ListTemplates(c *gin.Context) {
	var serviceID *string
	if sid := c.Query("service_id"); sid != "" {
		serviceID = &sid
	}

	templates, err := h.templateService.List(c.Request.Context(), serviceID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"items": templates})
}

// GetTemplate 获取模板详情 GET /api/templates/:id
func (h *Handler) GetTemplate(c *gin.Context) {
	templateID := c.Param("id")
	tpl, err := h.templateService.Get(c.Request.Context(), templateID)
	if err != nil {
		if errors.Is(err, template.ErrNotFound) {
			c.JSON(http.StatusNotFound, gin.H{"error": "模板不存在"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, tpl)
}

// UpdateTemplate 更新模板 PATCH /api/templates/:id
func (h *Handler) UpdateTemplate(c *gin.Context) {
	templateID := c.Param("id")
	var req template.UpdateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("参数错误: %v", err)})
		return
	}

	if err := h.templateService.Update(c.Request.Context(), templateID, &req); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// DeleteTemplate 删除模板 DELETE /api/templates/:id
func (h *Handler) DeleteTemplate(c *gin.Context) {
	templateID := c.Param("id")
	if err := h.templateService.Delete(c.Request.Context(), templateID); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusNoContent, nil)
}

// RenderTemplate 预览渲染模板 POST /api/templates/:id/render
func (h *Handler) RenderTemplate(c *gin.Context) {
	templateID := c.Param("id")

	var req struct {
		Data map[string]any `json:"data"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	subject, body, err := h.templateService.Render(c.Request.Context(), templateID, req.Data)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, template.RenderResponse{
		Subject: subject,
		Body:    body,
	})
}

// PresignUpload 生成 Presigned URL POST /api/presign
func (h *Handler) PresignUpload(c *gin.Context) {
	var req storage.PresignRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": fmt.Sprintf("参数错误: %v", err)})
		return
	}

	resp, err := h.storageService.GeneratePresignedURL(c.Request.Context(), &req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "生成上传链接失败"})
		return
	}

	c.JSON(http.StatusOK, resp)
}

// RegisterRoutes 注册路由
func (h *Handler) RegisterRoutes(r gin.IRouter) {
	svc := "service:" + h.audience

	eventsGroup := r.Group("/events", commoneventing.VerifyGinMiddleware(h.eventVerifier, commoneventing.VerifyOptions{}))
	{
		eventsGroup.POST("/mail", h.ConsumeMailEvent)
	}

	api := r.Group("/api")
	api.Use(h.guard.Require())
	{
		logs := api.Group("/logs")
		logs.Use(h.guard.Require(reqr.Relation(relation.Qualify("admin", svc))))
		{
			logs.GET("", h.QueryLogs)
			logs.GET("/stream", h.StreamLogs)
		}

		h.registerConfigCenterRoutes(api, svc)

		templates := api.Group("/templates")
		templates.Use(h.guard.Require(reqr.Relation(relation.Qualify("admin", svc))))
		{
			templates.POST("", h.CreateTemplate)
			templates.GET("", h.ListTemplates)
			templates.GET("/:id", h.GetTemplate)
			templates.PATCH("/:id", h.UpdateTemplate)
			templates.DELETE("/:id", h.DeleteTemplate)
			templates.POST("/:id/render", h.RenderTemplate)
		}

		api.POST("/presign", h.guard.Require(reqr.User(), reqr.Relation(relation.Qualify("editor", svc))), h.PresignUpload)
	}
}

// TemplateService 获取模板服务（供内部调用）
func (h *Handler) TemplateService() *template.Service {
	return h.templateService
}

// StorageService 获取存储服务（供内部调用）
func (h *Handler) StorageService() *storage.Service {
	return h.storageService
}

// Re-export types for external use
type (
	EmailTemplate  = models.EmailTemplate
	TemplateCreate = template.CreateRequest
	TemplateUpdate = template.UpdateRequest
)
