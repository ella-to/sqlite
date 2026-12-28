package realtime

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
)

// kind is the normalised type of a value being compared.
type kind uint8

const (
	kNull kind = iota
	kInt
	kFloat
	kString
)

type norm struct {
	k kind
	i int64
	f float64
	s string
}

// normalize maps the many Go representations of a SQL value onto four
// kinds. Booleans become 0/1 like in SQLite.
func normalize(v any) norm {
	switch v := v.(type) {
	case nil:
		return norm{k: kNull}
	case string:
		return norm{k: kString, s: v}
	case json.Number:
		if i, err := v.Int64(); err == nil {
			return norm{k: kInt, i: i}
		}
		if f, err := v.Float64(); err == nil {
			return norm{k: kFloat, f: f}
		}
		return norm{k: kString, s: v.String()}
	case int:
		return norm{k: kInt, i: int64(v)}
	case int64:
		return norm{k: kInt, i: v}
	case int32:
		return norm{k: kInt, i: int64(v)}
	case int16:
		return norm{k: kInt, i: int64(v)}
	case int8:
		return norm{k: kInt, i: int64(v)}
	case uint:
		return uintNorm(uint64(v))
	case uint64:
		return uintNorm(v)
	case uint32:
		return norm{k: kInt, i: int64(v)}
	case uint16:
		return norm{k: kInt, i: int64(v)}
	case uint8:
		return norm{k: kInt, i: int64(v)}
	case float64:
		return norm{k: kFloat, f: v}
	case float32:
		return norm{k: kFloat, f: float64(v)}
	case bool:
		if v {
			return norm{k: kInt, i: 1}
		}
		return norm{k: kInt, i: 0}
	case fmt.Stringer:
		return norm{k: kString, s: v.String()}
	}
	return norm{k: kString, s: fmt.Sprint(v)}
}

func uintNorm(u uint64) norm {
	if u > math.MaxInt64 {
		return norm{k: kFloat, f: float64(u)}
	}
	return norm{k: kInt, i: int64(u)}
}

// asNumber converts numeric text ("42", "1.5"), as found in JWT claims and
// query strings, into a number.
func (n norm) asNumber() (norm, bool) {
	switch n.k {
	case kInt, kFloat:
		return n, true
	case kString:
		if !maybeNumber(n.s) {
			return n, false
		}
		if i, err := strconv.ParseInt(n.s, 10, 64); err == nil {
			return norm{k: kInt, i: i}, true
		}
		if f, err := strconv.ParseFloat(n.s, 64); err == nil {
			return norm{k: kFloat, f: f}, true
		}
	}
	return n, false
}

// maybeNumber reports whether s starts like something strconv parses as a
// number, "inf" and "nan" included. Failed parses allocate, and comparing a
// number with an id like "user-42" fails for every subscriber.
func maybeNumber(s string) bool {
	if s == "" {
		return false
	}
	switch c := s[0]; c {
	case '+', '-', '.', 'i', 'I', 'n', 'N':
		return true
	default:
		return '0' <= c && c <= '9'
	}
}

// compare orders a and b. ok is false when either side is NULL, mirroring
// SQL where any comparison with NULL is unknown. A number and a numeric
// string compare as numbers, so an INTEGER owner_id matches the string "42"
// from a JWT subject.
func compare(a, b any) (c int, ok bool) {
	na, nb := normalize(a), normalize(b)
	if na.k == kNull || nb.k == kNull {
		return 0, false
	}
	if na.k == kString && nb.k == kString {
		return cmp.Compare(na.s, nb.s), true
	}
	if na.k == kString || nb.k == kString {
		xa, aNum := na.asNumber()
		xb, bNum := nb.asNumber()
		if !aNum || !bNum {
			// text never equals a number; order like SQLite (numbers < text)
			return cmp.Compare(rank(na), rank(nb)), true
		}
		na, nb = xa, xb
	}
	if na.k == kInt && nb.k == kInt {
		return cmp.Compare(na.i, nb.i), true
	}
	return cmp.Compare(na.float(), nb.float()), true
}

func (n norm) float() float64 {
	if n.k == kInt {
		return float64(n.i)
	}
	return n.f
}

func rank(n norm) int {
	if n.k == kString {
		return 1
	}
	return 0
}

func toInt(v any) (int64, bool) {
	n := normalize(v)
	if n.k == kString {
		n, _ = n.asNumber()
	}
	switch n.k {
	case kInt:
		return n.i, true
	case kFloat:
		return int64(n.f), true
	}
	return 0, false
}
