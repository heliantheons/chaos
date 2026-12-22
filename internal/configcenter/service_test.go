package configcenter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/heliantheons/common/metric"
)

type fakeRNacos struct {
	mu           sync.Mutex
	username     string
	password     string
	activeToken  string
	loginCount   atomic.Int32
	expireNext   atomic.Bool
	namespaces   map[string]rnacosNamespaceInfo
	configs      map[string]rnacosConfigInfo
	configDescs  map[string]string
	history      map[string][]rnacosConfigHistoryDTO
	nextHistID   int64
	nonEmptyNSID string
}

func newFakeRNacos(username, password string) *fakeRNacos {
	return &fakeRNacos{
		username: username,
		password: password,
		namespaces: map[string]rnacosNamespaceInfo{
			"": {NamespaceID: "", NamespaceName: "public", Type: "0"},
		},
		configs:     make(map[string]rnacosConfigInfo),
		configDescs: make(map[string]string),
		history:     make(map[string][]rnacosConfigHistoryDTO),
		nextHistID:  100,
	}
}

func (f *fakeRNacos) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/rnacos/api/console/v2/login/login" {
		f.handleLogin(w, r)
		return
	}

	f.mu.Lock()
	expectedToken := f.activeToken
	f.mu.Unlock()

	if f.expireNext.Swap(false) || expectedToken == "" || r.Header.Get("Token") != expectedToken {
		w.Header().Set("No-Login", "1")
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "NO_LOGIN",
			"msg":     "not logged in",
		})
		return
	}

	switch r.URL.Path {
	case "/rnacos/api/console/v2/namespaces/list":
		f.handleListNamespaces(w)
	case "/rnacos/api/console/v2/namespaces/add":
		f.handleAddNamespace(w, r)
	case "/rnacos/api/console/v2/namespaces/update":
		f.handleUpdateNamespace(w, r)
	case "/rnacos/api/console/v2/namespaces/remove":
		f.handleRemoveNamespace(w, r)
	case "/rnacos/api/console/v2/config/list":
		f.handleListConfigs(w, r)
	case "/rnacos/api/console/v2/config/info":
		f.handleGetConfig(w, r)
	case "/rnacos/api/console/v2/config/add":
		f.handleAddConfig(w, r)
	case "/rnacos/api/console/v2/config/remove":
		f.handleRemoveConfig(w, r)
	case "/rnacos/api/console/v2/config/history":
		f.handleListHistory(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeRNacos) handleLogin(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, "bad form", http.StatusBadRequest)
		return
	}
	user := r.FormValue("username")
	rawPass, err := base64.StdEncoding.DecodeString(r.FormValue("password"))
	if err != nil || user != f.username || string(rawPass) != f.password {
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "USER_CHECK_ERROR",
		})
		return
	}
	count := f.loginCount.Add(1)
	token := "tok-" + string(rune('a'+count))
	f.mu.Lock()
	f.activeToken = token
	f.mu.Unlock()

	writeTestJSON(w, map[string]any{
		"success": true,
		"data":    map[string]string{"token": token},
	})
}

func (f *fakeRNacos) handleListNamespaces(w http.ResponseWriter) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := make([]rnacosNamespaceInfo, 0, len(f.namespaces))
	for _, ns := range f.namespaces {
		list = append(list, ns)
	}
	writeTestJSON(w, map[string]any{"success": true, "data": list})
}

func (f *fakeRNacos) handleAddNamespace(w http.ResponseWriter, r *http.Request) {
	var param rnacosNamespaceInfo
	if err := json.NewDecoder(r.Body).Decode(&param); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, exists := f.namespaces[param.NamespaceID]; exists {
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "SYSTEM_ERROR",
			"message": "namespace is exist",
		})
		return
	}
	param.Type = "2"
	f.namespaces[param.NamespaceID] = param
	writeTestJSON(w, map[string]any{"success": true, "data": true})
}

func (f *fakeRNacos) handleUpdateNamespace(w http.ResponseWriter, r *http.Request) {
	var param rnacosNamespaceInfo
	if err := json.NewDecoder(r.Body).Decode(&param); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	existing, ok := f.namespaces[param.NamespaceID]
	if !ok {
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "SYSTEM_ERROR",
			"message": "namespace is not exist",
		})
		return
	}
	existing.NamespaceName = param.NamespaceName
	f.namespaces[param.NamespaceID] = existing
	writeTestJSON(w, map[string]any{"success": true, "data": true})
}

func (f *fakeRNacos) handleRemoveNamespace(w http.ResponseWriter, r *http.Request) {
	var param rnacosNamespaceInfo
	if err := json.NewDecoder(r.Body).Decode(&param); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if param.NamespaceID == f.nonEmptyNSID {
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "SYSTEM_ERROR",
			"message": "The namespace can't be deleted,because config or service data exists in the namespace",
		})
		return
	}
	delete(f.namespaces, param.NamespaceID)
	writeTestJSON(w, map[string]any{"success": true, "data": true})
}

func (f *fakeRNacos) handleListConfigs(w http.ResponseWriter, r *http.Request) {
	tenant := r.URL.Query().Get("tenant")
	f.mu.Lock()
	defer f.mu.Unlock()
	list := make([]rnacosConfigInfoDTO, 0)
	for composite, cfg := range f.configs {
		t, g, d := splitComposite(composite)
		if t != tenant {
			continue
		}
		list = append(list, rnacosConfigInfoDTO{
			Tenant:  t,
			Group:   g,
			DataID:  d,
			Content: cfg.Value,
			MD5:     cfg.MD5,
			Desc:    cfg.Desc,
		})
	}
	writeTestJSON(w, map[string]any{
		"success": true,
		"data": map[string]any{
			"totalCount": len(list),
			"list":       list,
		},
	})
}

func (f *fakeRNacos) handleGetConfig(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := makeComposite(q.Get("tenant"), q.Get("group"), q.Get("dataId"))
	f.mu.Lock()
	defer f.mu.Unlock()
	cfg, ok := f.configs[key]
	if !ok {
		writeTestJSON(w, map[string]any{
			"success": false,
			"code":    "SYSTEM_ERROR",
		})
		return
	}
	writeTestJSON(w, map[string]any{"success": true, "data": cfg})
}

func (f *fakeRNacos) handleAddConfig(w http.ResponseWriter, r *http.Request) {
	var param rnacosConfigParams
	if err := json.NewDecoder(r.Body).Decode(&param); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	key := makeComposite(param.Tenant, param.Group, param.DataID)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.configs[key] = rnacosConfigInfo{
		Value:      param.Content,
		MD5:        contentMD5(param.Content),
		ConfigType: param.ConfigType,
		Desc:       param.Desc,
	}
	f.nextHistID++
	f.history[key] = append([]rnacosConfigHistoryDTO{{
		ID:           f.nextHistID,
		Tenant:       param.Tenant,
		Group:        param.Group,
		DataID:       param.DataID,
		Content:      param.Content,
		ModifiedTime: time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC).UnixMilli(),
		OpUser:       f.username,
	}}, f.history[key]...)
	writeTestJSON(w, map[string]any{"success": true, "data": true})
}

func (f *fakeRNacos) handleRemoveConfig(w http.ResponseWriter, r *http.Request) {
	var param rnacosConfigParams
	if err := json.NewDecoder(r.Body).Decode(&param); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	key := makeComposite(param.Tenant, param.Group, param.DataID)
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.configs, key)
	writeTestJSON(w, map[string]any{"success": true, "data": true})
}

func (f *fakeRNacos) handleListHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	key := makeComposite(q.Get("tenant"), q.Get("group"), q.Get("dataId"))
	f.mu.Lock()
	defer f.mu.Unlock()
	items := f.history[key]
	writeTestJSON(w, map[string]any{
		"success": true,
		"data": map[string]any{
			"totalCount": len(items),
			"list":       items,
		},
	})
}

func writeTestJSON(w http.ResponseWriter, value any) {
	if err := json.NewEncoder(w).Encode(value); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func makeComposite(tenant, group, dataID string) string {
	return tenant + "\x00" + group + "\x00" + dataID
}

func splitComposite(key string) (string, string, string) {
	var parts [3]string
	idx := 0
	start := 0
	for i := 0; i < len(key) && idx < 2; i++ {
		if key[i] == 0 {
			parts[idx] = key[start:i]
			idx++
			start = i + 1
		}
	}
	parts[2] = key[start:]
	return parts[0], parts[1], parts[2]
}

func newTestService(t *testing.T, serverURL string) *Service {
	t.Helper()
	metrics, err := metric.New(metric.Config{Service: "chaos"})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := New(Config{
		Endpoint: serverURL,
		Username: "admin",
		Password: "s3cr3t-password!",
		Timeout:  5 * time.Second,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics)
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

func TestConfigLifecycleAndRollback(t *testing.T) {
	t.Parallel()
	fake := newFakeRNacos("admin", "s3cr3t-password!")
	fake.nonEmptyNSID = "prod-busy"
	server := httptest.NewServer(fake)
	defer server.Close()

	svc := newTestService(t, server.URL)
	ctx := context.Background()

	// Create and list namespaces
	ns, err := svc.CreateNamespace(ctx, CreateNamespaceRequest{ID: "prod", Name: "生产环境"})
	if err != nil {
		t.Fatalf("CreateNamespace() error = %v", err)
	}
	if ns.ID != "prod" || ns.Name != "生产环境" || ns.Builtin {
		t.Fatalf("unexpected namespace: %#v", ns)
	}

	if err := svc.UpdateNamespace(ctx, "prod", UpdateNamespaceRequest{Name: "生产环境主集群"}); err != nil {
		t.Fatalf("UpdateNamespace() error = %v", err)
	}

	// Duplicate namespace returns ErrConflict
	if _, err := svc.CreateNamespace(ctx, CreateNamespaceRequest{ID: "prod", Name: "dup"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for duplicate namespace, got %v", err)
	}

	// Non-empty namespace delete returns ErrConflict
	if err := svc.DeleteNamespace(ctx, "prod-busy"); !errors.Is(err, ErrConflict) {
		t.Fatalf("expected ErrConflict for non-empty namespace, got %v", err)
	}

	// Upsert v1 & v2 configs
	v1, err := svc.UpsertConfig(ctx, UpsertConfigRequest{
		NamespaceID: "prod",
		Group:       "DEFAULT_GROUP",
		DataID:      "aegis.toml",
		Content:     "timeout = 10\n",
		Type:        "toml",
		Desc:        "Aegis runtime",
	})
	if err != nil {
		t.Fatalf("UpsertConfig(v1) error = %v", err)
	}
	if v1.Type != "toml" || v1.MD5 == "" {
		t.Fatalf("unexpected v1: %#v", v1)
	}

	if _, err := svc.UpsertConfig(ctx, UpsertConfigRequest{
		NamespaceID: "prod",
		Group:       "DEFAULT_GROUP",
		DataID:      "aegis.toml",
		Content:     "timeout = 30\n",
		Type:        "toml",
		Desc:        "Aegis runtime",
	}); err != nil {
		t.Fatalf("UpsertConfig(v2) error = %v", err)
	}

	// List configs & verify summary
	listRes, err := svc.ListConfigs(ctx, ListConfigsOptions{NamespaceID: "prod", Page: 1, PageSize: 20})
	if err != nil {
		t.Fatalf("ListConfigs() error = %v", err)
	}
	if listRes.Total != 1 || len(listRes.Items) != 1 || listRes.Items[0].DataID != "aegis.toml" {
		t.Fatalf("unexpected list result: %#v", listRes)
	}

	// Trigger token expiry and confirm automatic re-login recovers transparently
	fake.expireNext.Store(true)
	histRes, err := svc.ListHistory(ctx, ListHistoryOptions{
		NamespaceID: "prod",
		Group:       "DEFAULT_GROUP",
		DataID:      "aegis.toml",
		Page:        1,
		PageSize:    20,
	})
	if err != nil {
		t.Fatalf("ListHistory() after expiry error = %v", err)
	}
	if len(histRes.Items) != 2 {
		t.Fatalf("expected 2 history items, got %d", len(histRes.Items))
	}
	if fake.loginCount.Load() != 2 {
		t.Fatalf("expected 2 logins (initial + refresh), got %d", fake.loginCount.Load())
	}

	// Rollback to v1 (oldest revision)
	oldest := histRes.Items[len(histRes.Items)-1]
	rb, err := svc.RollbackConfig(ctx, RollbackRequest{
		NamespaceID: "prod",
		Group:       "DEFAULT_GROUP",
		DataID:      "aegis.toml",
		HistoryID:   oldest.ID,
	})
	if err != nil {
		t.Fatalf("RollbackConfig() error = %v", err)
	}
	if rb.MD5 != v1.MD5 || rb.Type != "toml" {
		t.Fatalf("unexpected rollback result: %#v", rb)
	}

	detail, err := svc.GetConfig(ctx, ConfigKey{NamespaceID: "prod", Group: "DEFAULT_GROUP", DataID: "aegis.toml"})
	if err != nil {
		t.Fatalf("GetConfig() error = %v", err)
	}
	if detail.Content != "timeout = 10\n" {
		t.Fatalf("rolled back content = %q, want %q", detail.Content, "timeout = 10\n")
	}

	// Delete config and verify 404 mapping
	if err := svc.DeleteConfig(ctx, ConfigKey{NamespaceID: "prod", Group: "DEFAULT_GROUP", DataID: "aegis.toml"}); err != nil {
		t.Fatalf("DeleteConfig() error = %v", err)
	}
	if _, err := svc.GetConfig(ctx, ConfigKey{NamespaceID: "prod", Group: "DEFAULT_GROUP", DataID: "aegis.toml"}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestValidationGuards(t *testing.T) {
	t.Parallel()

	if _, err := ParseListConfigsOptions(url.Values{"namespace_id": {"__INNER_SYSTEM__"}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for system namespace, got %v", err)
	}
	if _, err := ParseListConfigsOptions(url.Values{"page_size": {"999"}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for oversized page_size, got %v", err)
	}
	if _, err := ParseConfigKey(url.Values{"group": {"DEFAULT_GROUP"}, "data_id": {"bad id with spaces"}}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("expected ErrInvalidInput for invalid data_id, got %v", err)
	}
	if NormalizeNamespaceID("public") != "" {
		t.Fatalf("expected public namespace to normalize to empty string")
	}
}
