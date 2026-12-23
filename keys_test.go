package miniredis

import (
	"strings"
	"testing"
)

func TestKeysSel(t *testing.T) {
	// Helper to test the selection behind KEYS
	// pattern -> cases -> should match?
	test := func(pat string, chk map[string]bool) {
		t.Helper()
		for key, expected := range chk {
			match := matchGlob(pat, key)
			if have, want := match, expected; have != want {
				t.Errorf("'%v' -> '%v'. have %v, want %v", pat, key, have, want)
			}
		}
	}
	test("aap", map[string]bool{
		"aap":         true,
		"aapnoot":     false,
		"nootaap":     false,
		"nootaapnoot": false,
		"AAP":         false,
	})
	test("aap*", map[string]bool{
		"aap":         true,
		"aapnoot":     true,
		"nootaap":     false,
		"nootaapnoot": false,
		"AAP":         false,
	})
	// No problem with regexp meta chars?
	test("(?:a)ap*", map[string]bool{
		"(?:a)ap!": true,
		"aap":      false,
	})
	test("*aap*", map[string]bool{
		"aap":         true,
		"aapnoot":     true,
		"nootaap":     true,
		"nootaapnoot": true,
		"AAP":         false,
		"a_a_p":       false,
	})
	test(`\*aap*`, map[string]bool{
		"*aap":     true,
		"aap":      false,
		"*aapnoot": true,
		"aapnoot":  false,
	})
	test(`aa?`, map[string]bool{
		"aap":  true,
		"aal":  true,
		"aaf":  true,
		"aa?":  true,
		"aap!": false,
	})
	test(`aa\?`, map[string]bool{
		"aap":  false,
		"aa?":  true,
		"aa?!": false,
	})
	test("aa[pl]", map[string]bool{
		"aap":  true,
		"aal":  true,
		"aaf":  false,
		"aa?":  false,
		"aap!": false,
	})
	test("[ab]a[pl]", map[string]bool{
		"aap":  true,
		"aal":  true,
		"bap":  true,
		"bal":  true,
		"aaf":  false,
		"cap":  false,
		"aa?":  false,
		"aap!": false,
	})
	test(`\[ab\]`, map[string]bool{
		"[ab]": true,
		"a":    false,
	})
	test(`[\[ab]`, map[string]bool{
		"[": true,
		"a": true,
		"b": true,
		"c": false,
		"]": false,
	})
	test(`[\[\]]`, map[string]bool{
		"[": true,
		"]": true,
		"c": false,
	})
	test(`\\ap`, map[string]bool{
		`\ap`:  true,
		`\\ap`: false,
	})
	// Escape a normal char
	test(`\foo`, map[string]bool{
		`foo`:  true,
		`\foo`: false,
	})

	// Ranges, also when they are reversed
	test("[a-c]", map[string]bool{
		"a": true,
		"b": true,
		"c": true,
		"d": false,
		"-": false,
	})
	test("[c-a]", map[string]bool{
		"b": true,
		"d": false,
		"-": false,
	})
	// Negated class
	test("[^ab]", map[string]bool{
		"a": false,
		"c": true,
		"^": true,
	})
	// In a class a \ escapes, and it's never something like a digit class
	test(`[\d]`, map[string]bool{
		"d": true,
		"7": false,
		`\`: false,
	})
	// No problem with regexp quotes?
	test(`\\E?`, map[string]bool{
		`\Ea`: true,
		`a`:   false,
	})
	// Works on bytes
	test("?", map[string]bool{
		"a":      true,
		"\n":     true,
		"\xff":   true,
		"\u00e9": false,
	})
	test("??", map[string]bool{
		"\u00e9": true,
	})
	test("\xff*", map[string]bool{
		"\xff\x00": true,
		"a":        false,
	})

	// Not closed character classes
	test("a[bc", map[string]bool{
		"ab":  true,
		"ad":  false,
		"abc": false,
	})
	test("ap[", map[string]bool{
		"ap":  false,
		"ap[": false,
	})
	test(`ap[\`, map[string]bool{
		`ap`:  false,
		`ap\`: true,
	})
	// Empty character class
	test("[]ap", map[string]bool{
		"ap":   false,
		"[]ap": false,
	})
	// Trailing \
	test(`ap\`, map[string]bool{
		`ap`:  false,
		`ap\`: true,
	})
	// Would take forever without the early exit
	test(strings.Repeat("a*", 40)+"b", map[string]bool{
		strings.Repeat("a", 200): false,
	})
}

func TestMatchKeys(t *testing.T) {
	t.Run("simple", func(t *testing.T) {
		m := matchKeys([]string{"a", "b", "c"}, "*")
		equals(t, []string{"a", "b", "c"}, m)
	})

	t.Run("newlines", func(t *testing.T) {
		m := matchKeys([]string{"a", "b\nb", "c"}, "*")
		equals(t, []string{"a", "b\nb", "c"}, m)
	})

	t.Run("no match", func(t *testing.T) {
		m := matchKeys([]string{"a", "b", "c"}, "[")
		equals(t, 0, len(m))
	})
}
