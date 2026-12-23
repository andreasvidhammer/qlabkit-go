package osc

import (
	"errors"
	"strconv"
	"strings"
)

// ParseLine turns console input like `/cue/1/name "My Cue" 3 0.5` into an
// address and typed args. Bare numbers become int32/float32, true/false become
// T/F, and everything else (or anything quoted) is a string.
func ParseLine(line string) (string, []any, error) {
	tokens, err := tokenize(line)
	if err != nil {
		return "", nil, err
	}
	if len(tokens) == 0 {
		return "", nil, errors.New("empty command")
	}
	address := tokens[0].text
	if !strings.HasPrefix(address, "/") {
		return "", nil, errors.New("address must start with /")
	}
	var args []any
	for _, t := range tokens[1:] {
		args = append(args, t.value())
	}
	return address, args, nil
}

type token struct {
	text   string
	quoted bool // at least partly
}

func (t token) value() any {
	if t.quoted {
		return t.text
	}
	if n, err := strconv.ParseInt(t.text, 10, 32); err == nil {
		return int32(n)
	}
	if f, err := strconv.ParseFloat(t.text, 32); err == nil {
		return float32(f)
	}
	if t.text == "true" || t.text == "false" {
		return t.text == "true"
	}
	return t.text
}

// tokenize splits s at blanks outside double quotes. A backslash inside
// quotes keeps the next character as it is.
func tokenize(s string) ([]token, error) {
	var tokens []token
	inToken, inQuote := false, false
	for i := 0; i < len(s); i++ {
		if !inQuote && (s[i] == ' ' || s[i] == '\t') {
			inToken = false
			continue
		}
		if !inToken {
			tokens = append(tokens, token{})
			inToken = true
		}
		t := &tokens[len(tokens)-1]
		if s[i] == '"' {
			inQuote = !inQuote
			t.quoted = true
			continue
		}
		if inQuote && s[i] == '\\' && i+1 < len(s) {
			i++
		}
		t.text += s[i : i+1]
	}
	if inQuote {
		return nil, errors.New("unterminated quote")
	}
	return tokens, nil
}
