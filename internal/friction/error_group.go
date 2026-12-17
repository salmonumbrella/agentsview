package friction

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	ErrorGroupKeyPrefix      = "fg1:"
	CorrectionGroupKeyPrefix = "fc1:"
)

// NormalizeCorrection preserves wording and internal punctuation.
func NormalizeCorrection(text string) string {
	if !utf8.ValidString(text) {
		return ""
	}
	return strings.TrimRight(strings.ToLower(strings.Join(strings.Fields(text), " ")), " .!?")
}

// CorrectionGroupKey groups matching replies independently of session titles.
func CorrectionGroupKey(text string) string {
	reply := NormalizeCorrection(text)
	if reply == "" {
		return ""
	}
	return groupKey(CorrectionGroupKeyPrefix, reply)
}

func groupKey(prefix string, parts ...string) string {
	h := sha256.New()
	write := func(part string) {
		h.Write([]byte(strconv.Itoa(len(part))))
		h.Write([]byte{':'})
		h.Write([]byte(part))
	}
	write(prefix)
	for _, part := range parts {
		write(part)
	}
	return prefix + hex.EncodeToString(h.Sum(nil))
}

var (
	// A source coordinate needs a complete diagnostic header and payload.
	// A naked :line:column or a filename-shaped image tag stays literal.
	tsColonDiagnostic = regexp.MustCompile(`^((?:[A-Za-z]:)?[^\s:]+\.[cm]?tsx?):[0-9]+:[0-9]+: (error TS[0-9]+: \S)`)
	tsParenDiagnostic = regexp.MustCompile(`^((?:[A-Za-z]:)?[^:\r\n]+\.[cm]?tsx?)\([0-9]+,[0-9]+\): (error TS[0-9]+: \S)`)
	// Codex's apply_patch result includes a measured wall time between the
	// exit code and Output header (see the archived custom_tool_call_output
	// in the parser tests). Exit code and everything after Output matter.
	codexPatchEnvelope = regexp.MustCompile(`^(Exit code: [0-9]+)\nWall time: [0-9]+(?:\.[0-9]+)? seconds\nOutput:\n`)
)

func isCodexPatchOutput(agent, tool, source string) bool {
	return agent == "codex" && tool == "apply_patch" && source == "custom_tool_call_output"
}

func codexPatchFailed(text string) bool {
	if strings.HasPrefix(text, "apply_patch verification failed: ") {
		return true
	}
	m := codexPatchEnvelope.FindStringSubmatch(text)
	return m != nil && m[1] != "Exit code: 0"
}

// ErrorGroupKey groups complete archived failure text, separately from fl1
// pattern identity. The caller only supplies text from the error finding's
// archived tool call, before trimming that finding for display.
func ErrorGroupKey(agent, tool, source, text string) string {
	if strings.TrimSpace(tool) == "" || strings.TrimSpace(text) == "" ||
		!utf8.ValidString(tool) || !utf8.ValidString(text) ||
		strings.Contains(text, TruncatedMarker) || strings.Contains(text, "[agentsview: persisted tool result truncated at ") {
		return ""
	}
	if isCodexPatchOutput(agent, tool, source) {
		if m := codexPatchEnvelope.FindStringSubmatchIndex(text); m != nil {
			body := text[m[1]:]
			if strings.TrimSpace(body) == "" {
				return ""
			}
			return groupKey(ErrorGroupKeyPrefix, tool, "codex.apply_patch", text[m[2]:m[3]], body)
		}
	}
	if m := tsColonDiagnostic.FindStringSubmatchIndex(text); m != nil {
		return groupKey(ErrorGroupKeyPrefix, tool, "typescript.colon", text[m[2]:m[3]], text[m[4]:])
	}
	if m := tsParenDiagnostic.FindStringSubmatchIndex(text); m != nil {
		return groupKey(ErrorGroupKeyPrefix, tool, "typescript.paren", text[m[2]:m[3]], text[m[4]:])
	}
	return groupKey(ErrorGroupKeyPrefix, tool, "literal", text)
}
