package key

import (
	"net"
	"net/http"
	"ratelimiter/internal/config"
	"strings"

	"github.com/golang-jwt/jwt/v5"
)

const (
	KeyGlobal = "global"
)

type Extractor struct{}

func NewExtractor() *Extractor {
	return &Extractor{}
}

func (e *Extractor) Extract(r *http.Request, route config.RouteConfig) []string {
	switch route.Granularity {
	case config.GranularityGlobal:
		return []string{KeyGlobal}
	case config.GranularityIP:
		return []string{e.extractIP(r)}
	case config.GranularityUser:
		return []string{e.extractUser(r, route)}
	case config.GranularityPath:
		return []string{e.extractPath(r)}
	case config.GranularityUserPath:
		return []string{
			e.extractUser(r, route),
			e.extractPath(r),
		}
	default:
		return []string{KeyGlobal}
	}
}

func (e *Extractor) extractIP(r *http.Request) string {
	ips := r.Header.Get("X-Forwarded-For")
	if ips != "" {
		ipList := strings.Split(ips, ",")
		for _, ip := range ipList {
			ip = strings.TrimSpace(ip)
			if isValidIP(ip) {
				return ip
			}
		}
	}

	ip := r.Header.Get("X-Real-IP")
	if ip != "" && isValidIP(ip) {
		return ip
	}

	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (e *Extractor) extractUser(r *http.Request, route config.RouteConfig) string {
	switch route.UserSource {
	case config.UserSourceJWT:
		return e.extractFromJWT(r, route)
	default:
		return e.extractFromHeader(r, route)
	}
}

func (e *Extractor) extractFromHeader(r *http.Request, route config.RouteConfig) string {
	headerName := route.UserHeader
	if headerName == "" {
		headerName = "X-User-ID"
	}
	userID := r.Header.Get(headerName)
	if userID == "" {
		return "anonymous"
	}
	return userID
}

func (e *Extractor) extractFromJWT(r *http.Request, route config.RouteConfig) string {
	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		return "anonymous"
	}

	parts := strings.Split(authHeader, " ")
	if len(parts) != 2 || strings.ToLower(parts[0]) != "bearer" {
		return "anonymous"
	}

	tokenStr := parts[1]
	secret := []byte(route.JWTSecret)

	token, _, err := jwt.NewParser().ParseUnverified(tokenStr, jwt.MapClaims{})
	if err != nil {
		return "anonymous"
	}

	if claims, ok := token.Claims.(jwt.MapClaims); ok {
		field := route.JWTField
		if field == "" {
			field = "user_id"
		}
		if userID, ok := claims[field]; ok {
			switch v := userID.(type) {
			case string:
				return v
			case float64:
				return string(rune(v))
			default:
				return "anonymous"
			}
		}
	}

	if len(secret) > 0 {
		_, err := jwt.Parse(tokenStr, func(token *jwt.Token) (interface{}, error) {
			return secret, nil
		})
		if err != nil {
			return "anonymous"
		}
	}

	return "anonymous"
}

func (e *Extractor) extractPath(r *http.Request) string {
	return r.URL.Path
}

func isValidIP(ip string) bool {
	return net.ParseIP(ip) != nil
}
