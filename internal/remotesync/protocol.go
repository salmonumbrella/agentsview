package remotesync

import (
	"fmt"
	"net/http"
	"strconv"
)

type IncompatibleProtocolError struct {
	Got  string
	Want string
}

func (e *IncompatibleProtocolError) Error() string {
	return fmt.Sprintf("remote sync protocol version %s is incompatible with %s", e.Got, e.Want)
}

const (
	// Version 3 requires workstation-side collection restrictions.
	ProtocolVersion = 3
	ProtocolHeader  = "X-AgentsView-Remote-Sync-Version"
)

func SetProtocolHeader(header http.Header) {
	header.Set(ProtocolHeader, strconv.Itoa(ProtocolVersion))
}

// ValidateCollectorProtocolHeader accepts legacy HTTP collectors; the server
// applies its own source policy regardless of the collector's version.
func ValidateCollectorProtocolHeader(header http.Header) error {
	if header.Get(ProtocolHeader) == "2" {
		return nil
	}
	return ValidateProtocolHeader(header)
}

func ValidateProtocolHeader(header http.Header) error {
	got := header.Get(ProtocolHeader)
	want := strconv.Itoa(ProtocolVersion)
	if got != want {
		if got == "" {
			got = "missing"
		}
		return &IncompatibleProtocolError{Got: got, Want: want}
	}
	return nil
}
