package main

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// FuzzValidGTINNeverPanics: any text is answered, and a text it accepts is 8, 12, 13 or 14 ASCII digits whose
// last digit is the check digit of the rest.
func FuzzValidGTINNeverPanics(f *testing.F) {
	for _, s := range []string{"", "4006381333931", "40063813339310", "4006381333932", "abcdefgh", "0000000", "00000000", "٤٠٠٦٣٨١٣٣٣٩٣١"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		if !validGTIN(s) {
			return
		}
		if n := len(s); n != 8 && n != 12 && n != 13 && n != 14 {
			t.Fatalf("accepted %q of length %d", s, n)
		}
		for i := 0; i < len(s); i++ {
			if s[i] < '0' || s[i] > '9' {
				t.Fatalf("accepted %q with a non-digit", s)
			}
		}
		if pbtCheckDigit(s[:len(s)-1]) != s[len(s)-1] {
			t.Fatalf("accepted %q with a wrong check digit", s)
		}
	})
}

// FuzzCleanTextIsCanonical: cleanText never panics and its answer is already clean: nothing changes if it is
// cleaned again, no control characters, no replacement character, no leading, trailing or doubled blank.
func FuzzCleanTextIsCanonical(f *testing.F) {
	for _, s := range []string{"", "  a  b  ", "a\tb\nc", "x\x00y", "\xff\xfe", "a\u00a0b", "é  ñ", "\u2028"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		got := cleanText(s)
		if cleanText(got) != got {
			t.Fatalf("cleanText(%q) = %q, which is not stable", s, got)
		}
		if got != strings.TrimSpace(got) || strings.Contains(got, "  ") || strings.ContainsRune(got, utf8.RuneError) || !utf8.ValidString(got) {
			t.Fatalf("cleanText(%q) = %q is not clean", s, got)
		}
		for _, r := range got {
			if unicode.IsControl(r) || (unicode.IsSpace(r) && r != ' ') {
				t.Fatalf("cleanText(%q) = %q keeps %U", s, got, r)
			}
		}
	})
}

// FuzzTruncateRunes: for any valid UTF-8 text and any limit the answer has at most n runes, is a prefix of the
// text, and is the text itself when it already fits.
func FuzzTruncateRunes(f *testing.F) {
	f.Add("héllo wörld", 5)
	f.Add("a b", 2)
	f.Add("", 0)
	f.Add("日本語", 1)
	f.Fuzz(func(t *testing.T, s string, n int) {
		if !utf8.ValidString(s) || n < 0 || n > 1<<12 {
			t.Skip()
		}
		got := truncateRunes(s, n)
		if utf8.RuneCountInString(s) <= n {
			if got != s {
				t.Fatalf("truncateRunes(%q, %d) = %q: it fits and must be unchanged", s, n, got)
			}
			return
		}
		// a cut is trimmed: a prefix of the text with its leading blanks dropped too
		if utf8.RuneCountInString(got) > n || !strings.HasPrefix(strings.TrimSpace(s), got) || !utf8.ValidString(got) {
			t.Fatalf("truncateRunes(%q, %d) = %q", s, n, got)
		}
	})
}

// FuzzBuildDescriptionFitsProductMaster: whatever the Open Food Facts brand, name and quantity, the
// description fits product-master's rune limit, is already clean text (no control characters or doubled
// blanks) and never repeats the brand when the name already starts with it.
func FuzzBuildDescriptionFitsProductMaster(f *testing.F) {
	f.Add("Coca-Cola", "Coca Cola Zero", "900g")
	f.Add("Nestlé, Maggi", "Noodles", "")
	f.Add("", "\x00\t", "1 l")
	f.Add("Yum", "Yummy noodles", "900 g")
	f.Fuzz(func(t *testing.T, brand, name, quantity string) {
		got := buildDescription(brand, name, quantity)
		if utf8.RuneCountInString(got) > maxDescriptionRunes {
			t.Fatalf("buildDescription(%q, %q, %q) has %d runes", brand, name, quantity, utf8.RuneCountInString(got))
		}
		// The one caller (openfoodfacts.go) drops a product whose cleaned name is empty first.
		if !utf8.ValidString(brand) || !utf8.ValidString(name) || !utf8.ValidString(quantity) || cleanText(name) == "" {
			return
		}
		if cleanText(got) != got {
			t.Fatalf("buildDescription(%q, %q, %q) = %q is not clean text", brand, name, quantity, got)
		}
		if b := cleanText(firstBrand(brand)); b != "" && startsWithWords(cleanText(name), b) && utf8.RuneCountInString(cleanText(name)) < 100 &&
			!strings.HasPrefix(got, cleanText(name)) {
			t.Fatalf("buildDescription(%q, %q, %q) = %q: the name already starts with the brand, so it must lead", brand, name, quantity, got)
		}
	})
}
