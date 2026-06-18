package config

import (
	"fmt"
	"ratelimiter/internal/logger"
	"strings"
	"sync"

	"github.com/spf13/viper"
)

type Algorithm string

const (
	AlgorithmTokenBucket   Algorithm = "token_bucket"
	AlgorithmLeakyBucket   Algorithm = "leaky_bucket"
	AlgorithmSlidingWindow Algorithm = "sliding_window"
)

type Granularity string

const (
	GranularityGlobal   Granularity = "global"
	GranularityIP       Granularity = "ip"
	GranularityUser     Granularity = "user"
	GranularityPath     Granularity = "path"
	GranularityUserPath Granularity = "user_path"
)

type UserSource string

const (
	UserSourceHeader UserSource = "header"
	UserSourceJWT    UserSource = "jwt"
)

type RouteConfig struct {
	Path         string              `mapstructure:"path" json:"path"`
	Method       string              `mapstructure:"method" json:"method"`
	Algorithm    Algorithm           `mapstructure:"algorithm" json:"algorithm"`
	Granularity  Granularity         `mapstructure:"granularity" json:"granularity"`
	Rate         float64             `mapstructure:"rate" json:"rate"`
	BucketSize   int64               `mapstructure:"bucket_size" json:"bucket_size"`
	WindowSec    int64               `mapstructure:"window_sec" json:"window_sec"`
	TimeoutMs    int64               `mapstructure:"timeout_ms" json:"timeout_ms"`
	StatusCode   int                 `mapstructure:"status_code" json:"status_code"`
	ResponseBody string              `mapstructure:"response_body" json:"response_body"`
	UserSource   UserSource          `mapstructure:"user_source" json:"user_source"`
	UserHeader   string              `mapstructure:"user_header" json:"user_header"`
	JWTSecret    string              `mapstructure:"jwt_secret" json:"jwt_secret"`
	JWTField     string              `mapstructure:"jwt_field" json:"jwt_field"`
	Headers      map[string][]string `mapstructure:"headers" json:"headers"`
}

type Config struct {
	mu             sync.RWMutex
	Server         ServerConfig            `mapstructure:"server" json:"server"`
	WhitelistIPs   []string                `mapstructure:"whitelist_ips" json:"whitelist_ips"`
	BlacklistIPs   []string                `mapstructure:"blacklist_ips" json:"blacklist_ips"`
	DefaultRoute   RouteConfig             `mapstructure:"default_route" json:"default_route"`
	Routes         map[string]RouteConfig  `mapstructure:"routes" json:"routes"`
	viper          *viper.Viper
	configPath     string
}

type ServerConfig struct {
	Port         int    `mapstructure:"port" json:"port"`
	LogLevel     string `mapstructure:"log_level" json:"log_level"`
	EnableMetrics bool  `mapstructure:"enable_metrics" json:"enable_metrics"`
}

func Load(configPath string) (*Config, error) {
	v := viper.New()
	v.SetConfigFile(configPath)
	v.SetConfigType("yaml")

	v.SetDefault("server.port", 8080)
	v.SetDefault("server.log_level", "info")
	v.SetDefault("server.enable_metrics", false)
	v.SetDefault("default_route.algorithm", AlgorithmTokenBucket)
	v.SetDefault("default_route.granularity", GranularityIP)
	v.SetDefault("default_route.rate", 10)
	v.SetDefault("default_route.bucket_size", 20)
	v.SetDefault("default_route.window_sec", 60)
	v.SetDefault("default_route.status_code", 429)
	v.SetDefault("default_route.response_body", `{"error":"rate limit exceeded"}`)
	v.SetDefault("default_route.user_source", UserSourceHeader)
	v.SetDefault("default_route.user_header", "X-User-ID")
	v.SetDefault("default_route.jwt_field", "user_id")

	if err := v.ReadInConfig(); err != nil {
		logger.Warn("config file not found, using defaults: %v", err)
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config: %w", err)
	}

	cfg.viper = v
	cfg.configPath = configPath

	return &cfg, nil
}

func (c *Config) Reload() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if err := c.viper.ReadInConfig(); err != nil {
		return fmt.Errorf("read config: %w", err)
	}

	if err := c.viper.Unmarshal(c); err != nil {
		return fmt.Errorf("unmarshal config: %w", err)
	}

	logger.Info("config reloaded successfully")
	return nil
}

func (c *Config) GetRouteConfig(path, method string) RouteConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()

	key := strings.ToLower(fmt.Sprintf("%s:%s", method, path))
	if route, ok := c.Routes[key]; ok {
		return mergeRouteConfig(route, c.DefaultRoute)
	}

	for pattern, route := range c.Routes {
		if matchPattern(pattern, path, method) {
			return mergeRouteConfig(route, c.DefaultRoute)
		}
	}

	return c.DefaultRoute
}

func (c *Config) UpdateRouteConfig(path, method string, route RouteConfig) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	key := strings.ToLower(fmt.Sprintf("%s:%s", method, path))
	c.Routes[key] = route
	c.viper.Set(fmt.Sprintf("routes.%s", key), route)

	logger.Info("route config updated: %s %s", method, path)
	return nil
}

func (c *Config) IsWhitelistIP(ip string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, wip := range c.WhitelistIPs {
		if wip == ip {
			return true
		}
	}
	return false
}

func (c *Config) IsBlacklistIP(ip string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()

	for _, bip := range c.BlacklistIPs {
		if bip == ip {
			return true
		}
	}
	return false
}

func (c *Config) GetServerConfig() ServerConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.Server
}

func (c *Config) GetAllRoutes() map[string]RouteConfig {
	c.mu.RLock()
	defer c.mu.RUnlock()

	routes := make(map[string]RouteConfig, len(c.Routes))
	for k, v := range c.Routes {
		routes[k] = v
	}
	return routes
}

func (c *Config) GetWhitelistIPs() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ips := make([]string, len(c.WhitelistIPs))
	copy(ips, c.WhitelistIPs)
	return ips
}

func (c *Config) GetBlacklistIPs() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ips := make([]string, len(c.BlacklistIPs))
	copy(ips, c.BlacklistIPs)
	return ips
}

func mergeRouteConfig(route, def RouteConfig) RouteConfig {
	if route.Algorithm == "" {
		route.Algorithm = def.Algorithm
	}
	if route.Granularity == "" {
		route.Granularity = def.Granularity
	}
	if route.Rate <= 0 {
		route.Rate = def.Rate
	}
	if route.BucketSize <= 0 {
		route.BucketSize = def.BucketSize
	}
	if route.WindowSec <= 0 {
		route.WindowSec = def.WindowSec
	}
	if route.StatusCode <= 0 {
		route.StatusCode = def.StatusCode
	}
	if route.ResponseBody == "" {
		route.ResponseBody = def.ResponseBody
	}
	if route.UserSource == "" {
		route.UserSource = def.UserSource
	}
	if route.UserHeader == "" {
		route.UserHeader = def.UserHeader
	}
	if route.JWTField == "" {
		route.JWTField = def.JWTField
	}
	return route
}

func matchPattern(pattern, path, method string) bool {
	parts := splitN(pattern, ":", 2)
	if len(parts) != 2 {
		return false
	}
	if parts[0] != method && parts[0] != "*" {
		return false
	}
	return matchPath(parts[1], path)
}

func matchPath(pattern, path string) bool {
	pParts := splitPattern(pattern)
	aParts := splitPattern(path)

	i, j := 0, 0
	for i < len(pParts) && j < len(aParts) {
		if pParts[i] == "*" {
			return true
		}
		if pParts[i] != aParts[j] && pParts[i] != ":" {
			return false
		}
		i++
		j++
	}

	return i == len(pParts) && j == len(aParts)
}

func splitPattern(s string) []string {
	var parts []string
	for _, p := range splitN(s, "/", -1) {
		if p != "" {
			if len(p) > 0 && p[0] == ':' {
				parts = append(parts, ":")
			} else {
				parts = append(parts, p)
			}
		}
	}
	return parts
}

func splitN(s, sep string, n int) []string {
	if n == 0 {
		return nil
	}
	if sep == "" {
		return []string{s}
	}
	var result []string
	for i := 0; i < len(s); {
		idx := index(s[i:], sep)
		if idx == -1 || (n > 0 && len(result) >= n-1) {
			result = append(result, s[i:])
			break
		}
		result = append(result, s[i:i+idx])
		i += idx + len(sep)
	}
	return result
}

func index(s, substr string) int {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return i
		}
	}
	return -1
}
