package auth

import (
	"net/mail"
	"strings"
)

const (
	RoleAdmin  = "admin"
	RoleViewer = "viewer"
)

type Principal struct {
	UserID int64
	Email  string
	Role   string // "admin" or "viewer"
}

func (p Principal) IsAdmin() bool {
	return p.Role == RoleAdmin
}

func NormalizeEmail(email string) string {
	return strings.ToLower(strings.TrimSpace(email))
}

// IsValidEmail reports whether email parses as a single RFC 5322 address with a
// non-empty local-part and a domain that contains a dot. Callers should pass an
// already-normalized email (see NormalizeEmail).
func IsValidEmail(email string) bool {
	normalized := NormalizeEmail(email)
	if normalized == "" {
		return false
	}
	addr, err := mail.ParseAddress(normalized)
	if err != nil {
		return false
	}
	if addr.Address != normalized {
		return false
	}
	at := strings.LastIndexByte(addr.Address, '@')
	if at <= 0 || at == len(addr.Address)-1 {
		return false
	}
	domain := addr.Address[at+1:]
	return len(domain) >= 3 && strings.Contains(domain[1:len(domain)-1], ".")
}
