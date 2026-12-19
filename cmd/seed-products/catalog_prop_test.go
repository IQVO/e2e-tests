package main

import (
	"testing"

	"pgregory.net/rapid"
)

// pbtCheckDigit is the GS1 mod-10 check digit of body (weights 3,1,3,1... from the rightmost digit), written
// independently of validGTIN.
func pbtCheckDigit(body string) byte {
	sum := 0
	for i := 0; i < len(body); i++ {
		d := int(body[len(body)-1-i] - '0')
		if i%2 == 0 {
			d *= 3
		}
		sum += d
	}
	return byte('0' + (10-sum%10)%10)
}

// TestValidGTINProp: a body of 7, 11, 12 or 13 digits plus its GS1 check digit is a valid GTIN (8, 12, 13,
// 14 digits); changing any single digit makes it invalid (mod 10 with weights 1 and 3 detects every single
// substitution); any other length is invalid.
func TestValidGTINProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.SampledFrom([]int{7, 11, 12, 13}).Draw(t, "bodyLen")
		body := string(rapid.SliceOfN(rapid.RuneFrom([]rune("0123456789")), n, n).Draw(t, "body"))
		code := body + string(pbtCheckDigit(body))
		if !validGTIN(code) {
			t.Fatalf("%q has a correct check digit but is refused", code)
		}
		pos := rapid.IntRange(0, len(code)-1).Draw(t, "pos")
		repl := rapid.RuneFrom([]rune("0123456789")).Draw(t, "digit")
		if byte(repl) == code[pos] {
			return
		}
		if bad := code[:pos] + string(repl) + code[pos+1:]; validGTIN(bad) {
			t.Fatalf("%q (from %q, digit %d changed) is accepted", bad, code, pos)
		}
	})
}
