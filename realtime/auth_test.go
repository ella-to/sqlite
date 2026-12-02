package realtime

import (
	"errors"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

var testSecret = []byte("test-secret-at-least-32-bytes-long!!")

func sign(t *testing.T, claims map[string]any) string {
	t.Helper()
	tok, err := SignJWT(testSecret, claims)
	if err != nil {
		t.Fatal(err)
	}
	return tok
}

func TestJWTRoundTrip(t *testing.T) {
	j := &JWT{Secret: testSecret}
	tok := sign(t, map[string]any{
		"sub":   "42",
		"role":  "authenticated",
		"roles": []string{"user", "editor"},
		"org":   7,
		"exp":   time.Now().Add(time.Hour).Unix(),
	})
	p, err := j.Verify(tok)
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "42" || !slices.Equal(p.Roles, []string{"authenticated", "user", "editor"}) {
		t.Fatalf("principal = %+v", p)
	}
	if p.Claim("org") != float64(7) {
		t.Fatalf("org claim = %v", p.Claim("org"))
	}
}

func TestJWTRejects(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	j := &JWT{Secret: testSecret, Issuer: "me", Audience: "app", Now: func() time.Time { return now }}
	good := map[string]any{"sub": "1", "iss": "me", "aud": "app", "exp": now.Add(time.Minute).Unix()}
	if _, err := j.Verify(sign(t, good)); err != nil {
		t.Fatalf("good token rejected: %v", err)
	}

	with := func(k string, v any) map[string]any {
		m := map[string]any{}
		for kk, vv := range good {
			m[kk] = vv
		}
		m[k] = v
		return m
	}
	valid := sign(t, good)
	parts := strings.Split(valid, ".")
	b64json := func(s string) string { return b64.EncodeToString([]byte(s)) }

	cases := map[string]string{
		"expired":        sign(t, with("exp", now.Add(-time.Second).Unix())),
		"not yet valid":  sign(t, with("nbf", now.Add(time.Minute).Unix())),
		"wrong issuer":   sign(t, with("iss", "evil")),
		"wrong audience": sign(t, with("aud", "other")),
		"bad signature":  parts[0] + "." + parts[1] + "." + b64.EncodeToString([]byte("nope")),
		"tampered":       parts[0] + "." + b64json(`{"sub":"admin","iss":"me","aud":"app"}`) + "." + parts[2],
		"alg none":       b64json(`{"alg":"none"}`) + "." + parts[1] + ".",
		"alg HS512":      b64json(`{"alg":"HS512"}`) + "." + parts[1] + "." + parts[2],
		"two parts":      parts[0] + "." + parts[1],
		"four parts":     valid + ".x",
		"garbage":        "!!!.???.***",
		"other secret":   func() string { s, _ := SignJWT([]byte("other"), good); return s }(),
	}
	for name, tok := range cases {
		if _, err := j.Verify(tok); !errors.Is(err, ErrUnauthorized) {
			t.Errorf("%s: err = %v", name, err)
		}
	}

	// audience may be an array
	if _, err := j.Verify(sign(t, with("aud", []string{"x", "app"}))); err != nil {
		t.Errorf("aud array: %v", err)
	}
	// leeway tolerates small clock skew
	jl := *j
	jl.Leeway = 5 * time.Second
	if _, err := jl.Verify(sign(t, with("exp", now.Add(-time.Second).Unix()))); err != nil {
		t.Errorf("leeway: %v", err)
	}
	// no secret configured never authenticates
	if _, err := (&JWT{}).Verify(valid); !errors.Is(err, ErrUnauthorized) {
		t.Errorf("empty secret: %v", err)
	}
}

func TestJWTAuthenticateRequest(t *testing.T) {
	j := &JWT{Secret: testSecret}
	tok := sign(t, map[string]any{"sub": "u1"})

	r := httptest.NewRequest("GET", "/", nil)
	if _, err := j.Authenticate(r); !errors.Is(err, ErrUnauthorized) {
		t.Fatalf("missing token: %v", err)
	}

	r.Header.Set("Authorization", "Bearer "+tok)
	if p, err := j.Authenticate(r); err != nil || p.ID != "u1" {
		t.Fatalf("header: %v %v", p, err)
	}

	r = httptest.NewRequest("GET", "/?access_token="+tok, nil)
	if p, err := j.Authenticate(r); err != nil || p.ID != "u1" {
		t.Fatalf("query: %v %v", p, err)
	}

	j.Anonymous = &Principal{Roles: []string{"anon"}}
	r = httptest.NewRequest("GET", "/", nil)
	p, err := j.Authenticate(r)
	if err != nil || p.ID != "" || !p.HasRole("anon") {
		t.Fatalf("anonymous: %v %v", p, err)
	}
	p.Roles[0] = "mutated"
	if j.Anonymous.Roles[0] != "anon" {
		t.Fatal("mutating one anonymous principal leaked into the template")
	}
}

func TestBearerToken(t *testing.T) {
	cases := map[string]string{
		"Bearer abc":   "abc",
		"bearer  abc ": "abc",
		"Basic abc":    "",
		"":             "",
	}
	for h, want := range cases {
		r := httptest.NewRequest("GET", "/", nil)
		if h != "" {
			r.Header.Set("Authorization", h)
		}
		if got := BearerToken(r); got != want {
			t.Errorf("%q: got %q want %q", h, got, want)
		}
	}
}
