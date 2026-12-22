package chaos

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestConfigCenterDisabledReturnsStatusAnd503(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := &Handler{
		logger: slog.New(slog.DiscardHandler),
	}
	router := gin.New()
	router.GET("/api/configs/status", h.GetConfigCenterStatus)
	router.GET("/api/configs", h.ListConfigs)
	router.PUT("/api/configs", h.UpsertConfig)

	statusReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/configs/status", nil)
	statusRec := httptest.NewRecorder()
	router.ServeHTTP(statusRec, statusReq)
	if statusRec.Code != http.StatusOK {
		t.Fatalf("status endpoint code = %d, want 200", statusRec.Code)
	}
	var payload struct {
		Enabled   bool `json:"enabled"`
		Reachable bool `json:"reachable"`
	}
	if err := json.Unmarshal(statusRec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal status response: %v", err)
	}
	if payload.Enabled || payload.Reachable {
		t.Fatalf("unexpected disabled status: %#v", payload)
	}

	listReq := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/configs", nil)
	listRec := httptest.NewRecorder()
	router.ServeHTTP(listRec, listReq)
	if listRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("list endpoint code = %d, want 503", listRec.Code)
	}

	upsertReq := httptest.NewRequestWithContext(t.Context(), http.MethodPut, "/api/configs", bytes.NewBufferString(`{}`))
	upsertRec := httptest.NewRecorder()
	router.ServeHTTP(upsertRec, upsertReq)
	if upsertRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("upsert endpoint code = %d, want 503", upsertRec.Code)
	}
}
