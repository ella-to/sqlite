package realtime

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
)

// ErrUnauthorized is returned by authenticators for missing or invalid
// credentials.
var ErrUnauthorized = errors.New("realtime: unauthorized")

// Authenticator resolves the principal of an HTTP request.
type Authenticator interface {
	Authenticate(r *http.Request) (*Principal, error)
}

// AuthFunc adapts a function to Authenticator.
type AuthFunc func(r *http.Request) (*Principal, error)

func (f AuthFunc) Authenticate(r *http.Request) (*Principal, error) { return f(r) }

// BearerToken extracts the access token of a request: the Authorization:
// Bearer header, or the access_token query parameter (browsers' EventSource
// cannot set headers).
func BearerToken(r *http.Request) string {
	if h := r.Header.Get("Authorization"); h != "" {
		if scheme, token, ok := strings.Cut(h, " "); ok && strings.EqualFold(scheme, "Bearer") {
			return strings.TrimSpace(token)
		}
	}
	return r.URL.Query().Get("access_token")
}

// JWT authenticates HS256 signed JSON Web Tokens, the format Supabase uses.
//
// The principal's ID is the "sub" claim and its roles come from the "roles"
// (array) and "role" (string) claims. Every claim is copied to
// Principal.Claims for use with Claim rules.
type JWT struct {
	// Secret is the HMAC key. Required.
	Secret []byte
	// Issuer and Audience, when set, must match the iss / aud claims.
	Issuer   string
	Audience string
	// Leeway tolerates clock skew when checking exp and nbf.
	Leeway time.Duration
	// Anonymous, when set, is the principal used for requests without a
	// token (e.g. &Principal{Roles: []string{"anon"}}). nil rejects them.
	Anonymous *Principal
	// Now overrides the clock, for tests.
	Now func() time.Time
}

var b64 = base64.RawURLEncoding

// Authenticate implements Authenticator.
func (j *JWT) Authenticate(r *http.Request) (*Principal, error) {
	token := BearerToken(r)
	if token == "" {
		if j.Anonymous != nil {
			return &Principal{
				ID:     j.Anonymous.ID,
				Roles:  slices.Clone(j.Anonymous.Roles),
				Claims: maps.Clone(j.Anonymous.Claims),
			}, nil
		}
		return nil, fmt.Errorf("%w: missing token", ErrUnauthorized)
	}
	return j.Verify(token)
}

// Verify checks a token and returns its principal.
func (j *JWT) Verify(token string) (*Principal, error) {
	if len(j.Secret) == 0 {
		return nil, fmt.Errorf("%w: JWT secret not configured", ErrUnauthorized)
	}
	header, rest, ok := strings.Cut(token, ".")
	if !ok {
		return nil, fmt.Errorf("%w: malformed token", ErrUnauthorized)
	}
	payload, sig, ok := strings.Cut(rest, ".")
	if !ok || strings.Contains(sig, ".") {
		return nil, fmt.Errorf("%w: malformed token", ErrUnauthorized)
	}

	var h struct {
		Alg string `json:"alg"`
	}
	if err := decodeSegment(header, &h); err != nil {
		return nil, err
	}
	// pinning the algorithm rejects "none" and algorithm confusion attacks
	if h.Alg != "HS256" {
		return nil, fmt.Errorf("%w: unsupported alg %q", ErrUnauthorized, h.Alg)
	}

	got, err := b64.DecodeString(sig)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed signature", ErrUnauthorized)
	}
	mac := hmac.New(sha256.New, j.Secret)
	mac.Write([]byte(token[:len(header)+1+len(payload)]))
	if !hmac.Equal(got, mac.Sum(nil)) {
		return nil, fmt.Errorf("%w: bad signature", ErrUnauthorized)
	}

	var claims map[string]any
	if err := decodeSegment(payload, &claims); err != nil {
		return nil, err
	}

	now := time.Now()
	if j.Now != nil {
		now = j.Now()
	}
	if exp, ok := numericClaim(claims, "exp"); ok && now.After(time.Unix(exp, 0).Add(j.Leeway)) {
		return nil, fmt.Errorf("%w: token expired", ErrUnauthorized)
	}
	if nbf, ok := numericClaim(claims, "nbf"); ok && now.Add(j.Leeway).Before(time.Unix(nbf, 0)) {
		return nil, fmt.Errorf("%w: token not valid yet", ErrUnauthorized)
	}
	if j.Issuer != "" && claims["iss"] != j.Issuer {
		return nil, fmt.Errorf("%w: wrong issuer", ErrUnauthorized)
	}
	if j.Audience != "" && !audienceMatches(claims["aud"], j.Audience) {
		return nil, fmt.Errorf("%w: wrong audience", ErrUnauthorized)
	}

	p := &Principal{Claims: claims}
	if sub, ok := claims["sub"].(string); ok {
		p.ID = sub
	}
	if role, ok := claims["role"].(string); ok && role != "" {
		p.Roles = append(p.Roles, role)
	}
	if roles, ok := claims["roles"].([]any); ok {
		for _, r := range roles {
			if s, ok := r.(string); ok && s != "" {
				p.Roles = append(p.Roles, s)
			}
		}
	}
	return p, nil
}

func decodeSegment(seg string, v any) error {
	raw, err := b64.DecodeString(seg)
	if err != nil {
		return fmt.Errorf("%w: malformed token", ErrUnauthorized)
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return fmt.Errorf("%w: malformed token", ErrUnauthorized)
	}
	return nil
}

func numericClaim(claims map[string]any, key string) (int64, bool) {
	switch v := claims[key].(type) {
	case float64:
		return int64(v), true
	case int64:
		return v, true
	case int:
		return int64(v), true
	case json.Number:
		n, err := v.Int64()
		return n, err == nil
	}
	return 0, false
}

func audienceMatches(aud any, want string) bool {
	switch a := aud.(type) {
	case string:
		return a == want
	case []any:
		for _, v := range a {
			if v == want {
				return true
			}
		}
	}
	return false
}

// SignJWT creates an HS256 token, e.g. for tests or a login endpoint:
//
//	token, _ := realtime.SignJWT(secret, map[string]any{
//		"sub": "42", "roles": []string{"user"}, "exp": time.Now().Add(time.Hour).Unix(),
//	})
func SignJWT(secret []byte, claims map[string]any) (string, error) {
	payload, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	unsigned := b64.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`)) + "." + b64.EncodeToString(payload)
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(unsigned))
	return unsigned + "." + b64.EncodeToString(mac.Sum(nil)), nil
}
