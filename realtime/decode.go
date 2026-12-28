package realtime

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// decodeRow decodes a row image: numbers become json.Number.
func decodeRow(raw []byte) (Row, error) {
	if len(raw) == 0 {
		return Row{}, nil
	}
	if r, ok := decodeFlatRow(raw); ok {
		return r, nil
	}
	return decodeAnyRow(raw)
}

func decodeAnyRow(raw []byte) (Row, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var r Row
	if err := dec.Decode(&r); err != nil {
		return nil, err
	}
	return r, nil
}

// decodeFlatRow decodes the compact, flat objects SQLite's json_object
// writes, with the strings of the row sharing one copy of raw. It only
// accepts what it is certain to decode exactly like encoding/json: access
// rules are evaluated on the result. Anything else (nested values, booleans,
// white space, malformed input) reports false and is left to decodeAnyRow.
func decodeFlatRow(raw []byte) (Row, bool) {
	if len(raw) < 2 || raw[0] != '{' {
		return nil, false
	}
	s := string(raw)
	if s == "{}" {
		return Row{}, true
	}
	// about one `,"` per column; bounded, as text may contain more
	r := make(Row, min(strings.Count(s, `,"`)+1, 64))
	for i := 1; ; i++ { // i is at the start of a key
		key, end, ok := flatString(s, i)
		if !ok || end >= len(s) || s[end] != ':' {
			return nil, false
		}
		i = end + 1
		if i >= len(s) {
			return nil, false
		}
		switch c := s[i]; {
		case c == '"':
			v, end, ok := flatString(s, i)
			if !ok {
				return nil, false
			}
			r[key], i = v, end
		case c == '-' || '0' <= c && c <= '9':
			end, ok := flatNumber(s, i)
			if !ok {
				return nil, false
			}
			r[key], i = json.Number(s[i:end]), end
		case strings.HasPrefix(s[i:], "null"):
			r[key] = nil
			i += len("null")
		default:
			return nil, false
		}
		if i >= len(s) {
			return nil, false
		}
		switch s[i] {
		case ',':
		case '}':
			return r, i == len(s)-1
		default:
			return nil, false
		}
	}
}

// flatString reads the string literal at s[i:], end is the index after its
// closing quote. Literals that are not plain text (escapes, invalid UTF-8)
// are unquoted by encoding/json.
func flatString(s string, i int) (v string, end int, ok bool) {
	if i >= len(s) || s[i] != '"' {
		return "", 0, false
	}
	start := i + 1
	ascii, escaped := true, false
	for i = start; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"':
			v = s[start:i]
			if !escaped && (ascii || utf8.ValidString(v)) {
				return v, i + 1, true
			}
			v, ok = unquote(s[start-1 : i+1])
			return v, i + 1, ok
		case c == '\\':
			escaped = true
			i++ // the escaped byte cannot end the literal
		case c < 0x20:
			return "", 0, false
		case c >= utf8.RuneSelf:
			ascii = false
		}
	}
	return "", 0, false
}

// unquote is separate from flatString so that only strings that need it pay
// for a result on the heap.
func unquote(literal string) (string, bool) {
	var v string
	err := json.Unmarshal([]byte(literal), &v)
	return v, err == nil
}

// flatNumber returns the end of the JSON number at s[i:].
func flatNumber(s string, i int) (end int, ok bool) {
	digits := func() bool {
		start := i
		for i < len(s) && '0' <= s[i] && s[i] <= '9' {
			i++
		}
		return i > start
	}
	if i < len(s) && s[i] == '-' {
		i++
	}
	if i < len(s) && s[i] == '0' {
		i++ // no leading zeros
	} else if !digits() {
		return 0, false
	}
	if i < len(s) && s[i] == '.' {
		i++
		if !digits() {
			return 0, false
		}
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		if !digits() {
			return 0, false
		}
	}
	return i, true
}

// appendJSONValue appends a decoded column value like json.Marshal does.
func appendJSONValue(dst []byte, v any) ([]byte, error) {
	switch v := v.(type) {
	case nil:
		return append(dst, "null"...), nil
	case string:
		if plainJSON(v) {
			dst = append(dst, '"')
			dst = append(dst, v...)
			return append(dst, '"'), nil
		}
	case json.Number:
		if end, ok := flatNumber(string(v), 0); ok && end == len(v) {
			return append(dst, v...), nil
		}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return dst, err
	}
	return append(dst, b...), nil
}

// plainJSON reports whether json.Marshal writes s between quotes unchanged.
func plainJSON(s string) bool {
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c < 0x20, c >= utf8.RuneSelf, c == '"', c == '\\', c == '<', c == '>', c == '&':
			return false
		}
	}
	return true
}
