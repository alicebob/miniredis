package miniredis

// matchGlob tests a key against the glob patterns from KEYS, SCAN, PSUBSCRIBE,
// &c. ('foo*', 'f??', 'f[a-z]', ...). Any pattern is valid, and it works on
// bytes, not on runes. This follows stringmatchlen() from Redis.
func matchGlob(pat, s string) bool {
	if pat == "*" {
		// Redis doesn't look at the string at all, which matters only for
		// the empty string.
		return true
	}
	matched, _ := matchGlobRec(pat, s)
	return matched
}

// matchGlobRec does the work for matchGlob. The second return value is set if
// a '*' couldn't match any suffix of s, in which case it's no use for the
// earlier '*'s to try longer matches. It avoids exponential run time.
func matchGlobRec(pat, s string) (bool, bool) {
	for len(pat) > 0 && len(s) > 0 {
		switch pat[0] {
		case '*':
			for len(pat) > 1 && pat[1] == '*' {
				pat = pat[1:]
			}
			if len(pat) == 1 {
				return true, false
			}
			for ; len(s) > 0; s = s[1:] {
				matched, stop := matchGlobRec(pat[1:], s)
				if matched || stop {
					return matched, stop
				}
			}
			return false, true
		case '?':
			pat = pat[1:]
		case '[':
			var matched bool
			matched, pat = matchGlobClass(pat[1:], s[0])
			if !matched {
				return false, false
			}
		default:
			if pat[0] == '\\' && len(pat) > 1 {
				// Forget the \, keep the next char.
				pat = pat[1:]
			}
			if pat[0] != s[0] {
				return false, false
			}
			pat = pat[1:]
		}
		s = s[1:]
		if len(s) == 0 {
			for len(pat) > 0 && pat[0] == '*' {
				pat = pat[1:]
			}
		}
	}
	return len(pat) == 0 && len(s) == 0, false
}

// matchGlobClass tests a character against a character class. pat is the
// pattern after the '['. Returns the pattern after the ']', which is optional
// if the class is the last thing in the pattern.
func matchGlobClass(pat string, c byte) (bool, string) {
	not := len(pat) > 0 && pat[0] == '^'
	if not {
		pat = pat[1:]
	}
	matched := false
	for len(pat) > 0 && pat[0] != ']' {
		switch {
		case pat[0] == '\\' && len(pat) >= 2:
			matched = matched || pat[1] == c
			pat = pat[2:]
		case len(pat) >= 3 && pat[1] == '-':
			start, end := pat[0], pat[2]
			if start > end {
				start, end = end, start
			}
			matched = matched || (start <= c && c <= end)
			pat = pat[3:]
		default:
			matched = matched || pat[0] == c
			pat = pat[1:]
		}
	}
	if len(pat) > 0 {
		pat = pat[1:] // the ']'
	}
	return matched != not, pat
}

// matchKeys filters only matching keys.
func matchKeys(keys []string, match string) []string {
	var res []string
	for _, k := range keys {
		if matchGlob(match, k) {
			res = append(res, k)
		}
	}
	return res
}
