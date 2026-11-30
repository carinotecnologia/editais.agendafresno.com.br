package auth

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AdminUser  string
	AdminPass  string
	AuthSecret string
}

type Service struct {
	cfg Config
}

func NewService(cfg Config) *Service {
	if cfg.AdminUser == "" {
		cfg.AdminUser = "admin"
	}
	if cfg.AdminPass == "" {
		cfg.AdminPass = "Carino2026!"
	}
	if cfg.AuthSecret == "" {
		cfg.AuthSecret = "EditaisSecretTokenKey2026!Agendafresno"
	}
	return &Service{cfg: cfg}
}

func (s *Service) Authenticate(user, pass string) (string, error) {
	if user != s.cfg.AdminUser || pass != s.cfg.AdminPass {
		return "", errors.New("credenciais inválidas")
	}

	exp := time.Now().Add(30 * 24 * time.Hour).Unix()
	payload := fmt.Sprintf("%s:%d", user, exp)
	mac := hmac.New(sha256.New, []byte(s.cfg.AuthSecret))
	mac.Write([]byte(payload))
	sig := hex.EncodeToString(mac.Sum(nil))

	token := fmt.Sprintf("%s:%d:%s", user, exp, sig)
	return token, nil
}

func (s *Service) ValidateToken(token string) (string, bool) {
	if token == "" {
		return "", false
	}
	parts := strings.Split(token, ":")
	if len(parts) != 3 {
		return "", false
	}
	user := parts[0]
	expStr := parts[1]
	sig := parts[2]

	exp, err := strconv.ParseInt(expStr, 10, 64)
	if err != nil || time.Now().Unix() > exp {
		return "", false
	}

	payload := fmt.Sprintf("%s:%d", user, exp)
	mac := hmac.New(sha256.New, []byte(s.cfg.AuthSecret))
	mac.Write([]byte(payload))
	expectedSig := hex.EncodeToString(mac.Sum(nil))

	if hmac.Equal([]byte(sig), []byte(expectedSig)) {
		return user, true
	}
	return "", false
}

func (s *Service) CheckRequestAuth(r *http.Request) (string, bool) {
	if cookie, err := r.Cookie("editais_auth"); err == nil {
		if user, ok := s.ValidateToken(cookie.Value); ok {
			return user, true
		}
	}
	authHeader := r.Header.Get("Authorization")
	if strings.HasPrefix(authHeader, "Bearer ") {
		token := strings.TrimPrefix(authHeader, "Bearer ")
		if user, ok := s.ValidateToken(token); ok {
			return user, true
		}
	}
	return "", false
}
