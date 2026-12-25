package parser

import (
	"regexp"
	"strings"
)

// herdrPeerEnvelope matches the whole tag herdr-core writes around text one
// agent sends another through hc. The text is not escaped, so it may span lines
// and hold its own </hc>; only the closing tag at the end counts. The <hc> tag
// without from is a status note from hc itself and does not match.
var herdrPeerEnvelope = regexp.MustCompile(
	`(?s)^<hc from="[^"\n]+"(?: reach="hc send [^"\n]+ when done or stuck")?>.*</hc>$`,
)

// isHerdrPeerMessage reports whether content is a herdr peer message and
// nothing else, so a prompt that quotes the tag stays the user's.
func isHerdrPeerMessage(content string) bool {
	return herdrPeerEnvelope.MatchString(strings.TrimSpace(content))
}
