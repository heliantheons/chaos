package config

import (
	"crypto/ecdh"
	"crypto/hpke"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"gorm.io/gorm"

	baseconfig "github.com/heliantheons/common/config"
	"github.com/heliantheons/common/crypto/asymmetric"
	pkgdb "github.com/heliantheons/common/database"
	commonlog "github.com/heliantheons/common/log"
	commonnacos "github.com/heliantheons/common/nacos"
)

const (
	// DefaultMailEventType 默认消费的邮箱验证码 Challenge 发起事件类型
	DefaultMailEventType = "com.heliantheons.challenge.email-code.initiated"
	// DefaultMailEventSource 默认信任的 Challenge 事件来源（Aegis SAT client_id）
	DefaultMailEventSource = "aegis"
)

// Cfg 返回 Chaos 配置单例
func Cfg() *baseconfig.Cfg {
	return baseconfig.Chaos()
}

// Validate 校验 Chaos 所有必需模块的启动配置。
func Validate() error {
	var errs []error
	for _, key := range []string{
		"db.url", "aegis.audience", "aegis.endpoint", "aegis.secret-key",
		"smtp.host", "smtp.port", "smtp.username", "smtp.password", "smtp.from",
		"r2.account-id", "r2.access-key-id", "r2.access-key-secret", "r2.bucket", "r2.domain",
		"loki.url", "loki.namespace",
	} {
		if strings.TrimSpace(Cfg().GetString(key)) == "" {
			errs = append(errs, fmt.Errorf("必需配置 %s 未设置", key))
		}
	}
	if _, err := GetAegisSecretKeyBytes(); err != nil {
		errs = append(errs, err)
	}
	if _, err := GetEventingVerifyKeys(); err != nil {
		errs = append(errs, err)
	}
	if _, err := GetEventingSealPrivateKeys(); err != nil {
		errs = append(errs, err)
	}
	if err := validateRNacos(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// GetAegisAudience 获取 Chaos 服务 audience（用于 token 验证）
func GetAegisAudience() string {
	audience := Cfg().GetString("aegis.audience")
	if audience == "" {
		return "chaos"
	}
	return audience
}

// GetAegisEndpoint 获取 Aegis HTTP API 端点（用于拉取公钥与调用 /check）。
func GetAegisEndpoint() string {
	endpoint := strings.TrimRight(Cfg().GetString("aegis.endpoint"), "/")
	if endpoint == "" {
		return "https://aegis.heliannuuthus.com/api"
	}
	return endpoint
}

// GetAegisSecretKeyBytes 获取 Chaos 服务的 48 字节 token seed。
func GetAegisSecretKeyBytes() ([]byte, error) {
	secret := Cfg().GetString("aegis.secret-key")
	if secret == "" {
		return nil, fmt.Errorf("chaos aegis.secret-key 未配置")
	}
	seed, err := base64.RawURLEncoding.DecodeString(secret)
	if err != nil {
		return nil, fmt.Errorf("解码 chaos aegis.secret-key 失败: %w", err)
	}
	if len(seed) != 48 {
		return nil, fmt.Errorf("chaos aegis.secret-key 长度错误: 期望 48 字节 seed, 实际 %d 字节", len(seed))
	}
	return seed, nil
}

// GetSMTPHost 获取 SMTP 主机
func GetSMTPHost() string {
	return Cfg().GetString("smtp.host")
}

// GetSMTPPort 获取 SMTP 端口
func GetSMTPPort() int {
	port := Cfg().GetInt("smtp.port")
	if port == 0 {
		return 587
	}
	return port
}

// GetSMTPUsername 获取 SMTP 用户名
func GetSMTPUsername() string {
	return Cfg().GetString("smtp.username")
}

// GetSMTPPassword 获取 SMTP 密码
func GetSMTPPassword() string {
	return Cfg().GetString("smtp.password")
}

// GetSMTPFrom 获取发件人地址
func GetSMTPFrom() string {
	return Cfg().GetString("smtp.from")
}

// GetSMTPFromName 获取发件人名称
func GetSMTPFromName() string {
	name := Cfg().GetString("smtp.from-name")
	if name == "" {
		return "Helios"
	}
	return name
}

// GetMailEventType 返回邮箱消费层订阅的 CloudEvent type。
func GetMailEventType() string {
	if typ := strings.TrimSpace(Cfg().GetString("eventing.mail-event-type")); typ != "" {
		return typ
	}
	return DefaultMailEventType
}

// GetMailEventSource 返回邮箱消费层信任的 CloudEvent source（对应发布方 SAT client_id）。
func GetMailEventSource() string {
	if src := strings.TrimSpace(Cfg().GetString("eventing.mail-event-source")); src != "" {
		return src
	}
	return DefaultMailEventSource
}

// GetEventingVerifyKeys 解析 Keryx 出站签名验签公钥集合（格式 kid1:pub1,kid2:pub2）。
// 对应 config key: eventing.verify-keys / 环境变量: CHAOS_EVENTING_VERIFY_KEYS。
func GetEventingVerifyKeys() (*asymmetric.Ed25519Verifier, error) {
	spec := strings.TrimSpace(Cfg().GetString("eventing.verify-keys"))
	if spec == "" {
		return nil, errors.New("必需配置 eventing.verify-keys 未设置")
	}
	verifier, err := asymmetric.NewEd25519VerifierFromSpec(spec)
	if err != nil {
		return nil, fmt.Errorf("解析 eventing.verify-keys 失败: %w", err)
	}
	return verifier, nil
}

// GetEventingSealPrivateKeys 解析用于解封邮箱验证码信封的 HPKE X25519 私钥集合（格式 kid1:priv1,kid2:priv2）。
// 对应 config key: eventing.seal-private-keys / 环境变量: CHAOS_EVENTING_SEAL_PRIVATE_KEYS。
func GetEventingSealPrivateKeys() (*asymmetric.HPKEOpener, error) {
	spec := strings.TrimSpace(Cfg().GetString("eventing.seal-private-keys"))
	if spec == "" {
		return nil, errors.New("必需配置 eventing.seal-private-keys 未设置")
	}
	opener, err := asymmetric.NewHPKEOpenerFromSpec(hpke.DHKEM(ecdh.X25519()), spec)
	if err != nil {
		return nil, fmt.Errorf("解析 eventing.seal-private-keys 失败: %w", err)
	}
	return opener, nil
}

// GetLokiURL returns the cluster-internal Loki gateway used by the controlled
// Chaos log-query proxy. It is never exposed to browser clients.
func GetLokiURL() string { return Cfg().GetString("loki.url") }

// GetLokiNamespace returns the Kubernetes namespace visible through the
// controlled Chaos log-query proxy.
func GetLokiNamespace() string { return Cfg().GetString("loki.namespace") }

// GetRNacosURL returns the cluster-internal r-nacos Console API base URL.
// When empty, Chaos disables the config-center management module.
func GetRNacosURL() string {
	return strings.TrimRight(strings.TrimSpace(Cfg().GetString("rnacos.url")), "/")
}

// GetRNacosUsername returns the service account username used by Chaos to authenticate to r-nacos.
func GetRNacosUsername() string { return strings.TrimSpace(Cfg().GetString("rnacos.username")) }

// GetRNacosPassword returns the service account password used by Chaos to authenticate to r-nacos.
func GetRNacosPassword() string { return Cfg().GetString("rnacos.password") }

// GetRNacosTimeout returns the HTTP timeout for upstream r-nacos requests.
func GetRNacosTimeout() time.Duration {
	seconds := Cfg().GetInt("rnacos.timeout")
	if seconds < 2 || seconds > 60 {
		return 10 * time.Second
	}
	return time.Duration(seconds) * time.Second
}

// GetNacosConfig returns the official Nacos Go SDK v2 configuration used by Chaos
// to pull and live-watch its own runtime configuration from cluster r-nacos.
// Returns enabled=false when nacos.server-addr is empty.
func GetNacosConfig() (commonnacos.Config, bool) {
	serverAddr := strings.TrimSpace(Cfg().GetString("nacos.server-addr"))
	if serverAddr == "" {
		return commonnacos.Config{}, false
	}
	dataID := strings.TrimSpace(Cfg().GetString("nacos.data-id"))
	if dataID == "" {
		dataID = "chaos.toml"
	}
	timeout := Cfg().GetDuration("nacos.timeout")
	if timeout <= 0 {
		timeout = commonnacos.DefaultTimeout
	}
	var grpcPort uint64
	if rawPort := Cfg().GetInt("nacos.grpc-port"); rawPort > 0 && rawPort <= 65535 {
		grpcPort = uint64(rawPort)
	}
	return commonnacos.Config{
		ServerAddr:  serverAddr,
		GRPCPort:    grpcPort,
		NamespaceID: Cfg().GetString("nacos.namespace"),
		Group:       Cfg().GetString("nacos.group"),
		DataID:      dataID,
		Format:      Cfg().GetString("nacos.format"),
		Username:    Cfg().GetString("nacos.username"),
		Password:    Cfg().GetString("nacos.password"),
		Timeout:     timeout,
		LogLevel:    Cfg().GetString("nacos.log-level"),
	}, true
}

// GetCloudflareR2AccessKeyID 获取 R2 Access Key ID
func GetCloudflareR2AccessKeyID() string {
	return Cfg().GetString("r2.access-key-id")
}

// GetCloudflareR2AccessKeySecret 获取 R2 Access Key Secret
func GetCloudflareR2AccessKeySecret() string {
	return Cfg().GetString("r2.access-key-secret")
}

// GetCloudflareR2Bucket 获取 R2 Bucket 名称
func GetCloudflareR2Bucket() string {
	return Cfg().GetString("r2.bucket")
}

// GetCloudflareR2Endpoint 获取 R2 Endpoint（根据 Account ID 构建）
func GetCloudflareR2Endpoint() string {
	accountID := Cfg().GetString("r2.account-id")
	if accountID == "" {
		return ""
	}
	return "https://" + accountID + ".r2.cloudflarestorage.com"
}

// GetCloudflareR2PublicURL 获取 R2 公开访问 URL
func GetCloudflareR2PublicURL() string {
	return Cfg().GetString("r2.domain")
}

// InitDB initializes the Chaos database connection.
func InitDB(logger *slog.Logger) (*gorm.DB, error) {
	dsn := Cfg().GetString("db.url")
	db, err := pkgdb.Connect(dsn, pkgdb.WithLogWriter(commonlog.GormWriter(logger)))
	if err != nil {
		return nil, fmt.Errorf("连接 Chaos 数据库失败: %w", err)
	}
	logger.Info("数据库连接成功", "database", "chaos")
	return db, nil
}

func validateRNacos() error {
	rawURL := strings.TrimSpace(GetRNacosURL())
	if rawURL == "" {
		return nil
	}
	var errs []error
	parsed, err := url.Parse(rawURL)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		errs = append(errs, fmt.Errorf("配置 rnacos.url 无效"))
	}
	if strings.TrimSpace(GetRNacosUsername()) == "" {
		errs = append(errs, fmt.Errorf("配置 rnacos.url 后必须设置 rnacos.username"))
	}
	if GetRNacosPassword() == "" {
		errs = append(errs, fmt.Errorf("配置 rnacos.url 后必须设置 rnacos.password"))
	}
	return errors.Join(errs...)
}
