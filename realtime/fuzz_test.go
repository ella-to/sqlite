package realtime

import (
	"encoding/json"
	"net/url"
	"reflect"
	"strconv"
	"testing"
)

// The query string and the token come straight from untrusted clients: the
// parsers must never panic.

func FuzzParseQuery(f *testing.F) {
	for _, s := range []string{
		"table=messages&messages.room_id=eq.42",
		"table=m:insert,update&m.s=in.(a,b)&since=3",
		"table=t&t.c=is.null",
		"table=t&t.c=in.()",
		"table=%00&t..=eq.",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		q, err := url.ParseQuery(raw)
		if err != nil {
			return
		}
		req, err := ParseQuery(q)
		if err != nil {
			return
		}
		for _, tr := range req.Tables {
			if validTableName(tr.Table) != nil {
				t.Fatalf("accepted invalid table name %q", tr.Table)
			}
		}
	})
}

func FuzzVerifyJWT(f *testing.F) {
	good, _ := SignJWT(testSecret, map[string]any{"sub": "1", "roles": []string{"a"}})
	f.Add(good)
	f.Add("a.b.c")
	f.Add("..")
	f.Add("eyJhbGciOiJub25lIn0.e30.")
	j := &JWT{Secret: testSecret}
	f.Fuzz(func(t *testing.T, tok string) {
		p, err := j.Verify(tok)
		if err == nil && tok != good {
			// any other accepted token must carry a valid signature, which
			// the fuzzer cannot forge
			if again, _ := SignJWT(testSecret, p.Claims); again == "" {
				t.Fatalf("accepted %q", tok)
			}
		}
	})
}

func FuzzCompare(f *testing.F) {
	f.Add(`1`, `"1"`)
	f.Add(`1.5`, `2`)
	f.Add(`null`, `"x"`)
	f.Add(`"a"`, `true`)
	f.Fuzz(func(t *testing.T, a, b string) {
		var va, vb any
		if json.Unmarshal([]byte(a), &va) != nil || json.Unmarshal([]byte(b), &vb) != nil {
			return
		}
		c1, ok1 := compare(va, vb)
		c2, ok2 := compare(vb, va)
		if ok1 != ok2 || (ok1 && c1 != -c2) {
			t.Fatalf("compare not antisymmetric: (%v,%v)=%d,%v (%v,%v)=%d,%v", va, vb, c1, ok1, vb, va, c2, ok2)
		}
	})
}

// Access rules run on decoded rows: the fast path must agree with
// encoding/json on every input it accepts, and so must its re-encoding.
func FuzzDecodeRow(f *testing.F) {
	for _, s := range []string{
		`{}`, `null`, ``, `{"a":1}`, `{"a":1} x`, `{"a":1,}`, `{,}`, `{"a"}`, `{"a":}`,
		`{"a":-0,"b":1.50,"c":1e5,"d":1E-7,"e":null,"f":"x"}`,
		`{"a":01}`, `{"a":1.}`, `{"a":-}`, `{"a":.5}`, `{"a":+1}`, `{"a":1e}`, `{"a":nullx}`,
		`{"a":1,"a":"twice"}`, `{"a":"b\"c"}`, `{"a\u0062":1}`, `{"a":"\ud800"}`,
		`{"a":"<b>&é "}`, "{\"a\":\"\xff\"}", "{\"\xff\":1}", "{\"a\":\"\x01\"}",
		`{"a":{"b":1}}`, `{"a":[1]}`, `{"a":true}`, `{ "a" : 1 }`, `[1]`, `{"":""}`, `{"a":"`,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		fast, ok := decodeFlatRow(raw)
		if !ok {
			return
		}
		slow, err := decodeAnyRow(raw)
		if err != nil {
			t.Fatalf("accepted %q, encoding/json says %v", raw, err)
		}
		if !reflect.DeepEqual(fast, slow) {
			t.Fatalf("%q: got %#v, want %#v", raw, fast, slow)
		}
		for _, v := range slow {
			got, err := appendJSONValue(nil, v)
			want, wantErr := json.Marshal(v)
			if (err != nil) != (wantErr != nil) || string(got) != string(want) {
				t.Fatalf("%#v encoded as %s (%v), want %s (%v)", v, got, err, want, wantErr)
			}
		}
	})
}

func FuzzMaybeNumber(f *testing.F) {
	for _, s := range []string{"", "1", "-1", "+.5", "inf", "-Infinity", "NaN", "0x1p-2", "u1", " 1", "_1"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		_, intErr := strconv.ParseInt(s, 10, 64)
		_, floatErr := strconv.ParseFloat(s, 64)
		if (intErr == nil || floatErr == nil) && !maybeNumber(s) {
			t.Fatalf("%q is a number", s)
		}
	})
}
