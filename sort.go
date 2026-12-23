package miniredis

// Helpers for the SORT command.

import (
	"errors"
	"math"
	"sort"
	"strconv"
	"strings"
)

type sortOpts struct {
	key      string
	by       string
	withBy   bool
	offset   int64
	count    int64 // negative for no limit
	get      []string
	desc     bool
	alpha    bool
	store    string
	withDest bool
}

// sortParse parses the SORT and SORT_RO arguments.
func sortParse(args []string, readOnly bool) (*sortOpts, error) {
	opts := sortOpts{
		key:   args[0],
		count: -1,
	}
	args = args[1:]
	for len(args) > 0 {
		left := len(args) - 1
		switch opt := strings.ToUpper(args[0]); {
		case opt == "ASC":
			opts.desc = false
			args = args[1:]
		case opt == "DESC":
			opts.desc = true
			args = args[1:]
		case opt == "ALPHA":
			opts.alpha = true
			args = args[1:]
		case opt == "LIMIT" && left >= 2:
			if err := optInt64Simple(args[1], &opts.offset); err != nil {
				return nil, err
			}
			if err := optInt64Simple(args[2], &opts.count); err != nil {
				return nil, err
			}
			args = args[3:]
		case opt == "STORE" && left >= 1 && !readOnly:
			opts.store, opts.withDest = args[1], true
			args = args[2:]
		case opt == "BY" && left >= 1:
			opts.by, opts.withBy = args[1], true
			args = args[2:]
		case opt == "GET" && left >= 1:
			opts.get = append(opts.get, args[1])
			args = args[2:]
		default:
			return nil, errors.New(msgSyntaxError)
		}
	}
	return &opts, nil
}

// limit gives the Go offsets of the elements selected by LIMIT, out of n.
func (o *sortOpts) limit(n int) (int, int) {
	start, end := 0, n
	if o.offset >= int64(n) {
		start = n
	} else if o.offset > 0 {
		start = int(o.offset)
	}
	if o.count >= 0 && o.count < int64(n-start) {
		end = start + int(o.count)
	}
	return start, end
}

// sortElem is an element with the thing to sort it by.
type sortElem struct {
	value    string
	score    float64
	weight   string
	noWeight bool // the BY key doesn't exist
}

// sorted returns the sorted elements of a list, set, or sorted set, with the
// LIMIT applied. The key is allowed not to exist. inScript is whether this
// runs from Lua.
func (db *RedisDB) sorted(opts *sortOpts, inScript bool) ([]string, error) {
	var (
		values []string
		by     = opts.by
		withBy = opts.withBy
		alpha  = opts.alpha
		// A BY pattern without '*' is the same for every element, so there is
		// nothing to sort. Commonly used as "BY nosort".
		dontSort = withBy && !strings.Contains(by, "*")
	)

	switch db.t(opts.key) {
	case "":
	case keyTypeList:
		values = append(values, db.listKeys[opts.key]...)
	case keyTypeSet:
		values = db.setMembers(opts.key)
		if dontSort && (opts.withDest || inScript) {
			// Redis wants a consistent order here.
			dontSort, withBy, alpha = false, false, true
		}
	case keyTypeSortedSet:
		values = db.ssetMembers(opts.key)
	default:
		return nil, ErrWrongType
	}

	if dontSort {
		// Lists and sorted sets do keep their own order. Sets have none.
		if opts.desc && db.t(opts.key) != keyTypeSet {
			reverseSlice(values)
		}
		start, end := opts.limit(len(values))
		return values[start:end], nil
	}

	elems := make([]sortElem, len(values))
	for i, v := range values {
		e := sortElem{value: v, weight: v}
		if withBy {
			w, ok := db.sortLookup(by, v)
			e.weight, e.noWeight = w, !ok
		}
		if !alpha && !e.noWeight {
			score, ok := sortFloat(e.weight)
			if !ok {
				return nil, errors.New(msgSortNotDouble)
			}
			e.score = score
		}
		elems[i] = e
	}

	sort.SliceStable(elems, func(i, j int) bool {
		a, b := elems[i], elems[j]
		if opts.desc {
			a, b = b, a
		}
		if !alpha {
			if a.score != b.score {
				return a.score < b.score
			}
			return a.value < b.value
		}
		if a.noWeight || b.noWeight {
			return a.noWeight && !b.noWeight
		}
		return a.weight < b.weight
	})

	start, end := opts.limit(len(elems))
	res := make([]string, 0, end-start)
	for _, e := range elems[start:end] {
		res = append(res, e.value)
	}
	return res, nil
}

// sortLookup finds the value for a BY or GET pattern, which is one of:
//   - "#": the element itself. Only for GET.
//   - "weight_*": the string key, with the '*' replaced by the element.
//   - "weight_*->field": the field of the hash key.
//
// Returns false if there is no such value.
func (db *RedisDB) sortLookup(pat, elem string) (string, bool) {
	if pat == "#" {
		return elem, true
	}

	star := strings.Index(pat, "*")
	if star < 0 {
		return "", false
	}
	prefix, postfix := pat[:star], pat[star+1:]

	// "->" without a field name is simply part of the key.
	if i := strings.Index(postfix, "->"); i >= 0 && i+2 < len(postfix) {
		key, field := prefix+elem+postfix[:i], postfix[i+2:]
		if db.t(key) != keyTypeHash {
			return "", false
		}
		v, ok := db.hashKeys[key][field]
		return v, ok
	}

	key := prefix + elem + postfix
	if db.t(key) != keyTypeString {
		return "", false
	}
	return db.stringKeys[key], true
}

// sortFloat parses a number the way SORT does it, which is stricter than what
// Go accepts. Numbers which are out of range are fine. An empty string is 0.
func sortFloat(s string) (float64, bool) {
	if s == "" {
		return 0, true
	}
	if strings.ContainsAny(s, "xX_") {
		return 0, false
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil && !errors.Is(err, strconv.ErrRange) {
		return 0, false
	}
	return f, !math.IsNaN(f)
}
