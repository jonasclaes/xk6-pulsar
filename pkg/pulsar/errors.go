package pulsar

import (
	"fmt"
)

// PulsarError represents an error in the Pulsar extension.
type PulsarError struct {
	Message string
	Code    string
}

// NewPulsarError creates a new PulsarError.
func NewPulsarError(message string) *PulsarError {
	return &PulsarError{
		Message: message,
		Code:    "PULSAR_ERROR",
	}
}

// Error implements the error interface.
func (e *PulsarError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s: %s", e.Code, e.Message)
	}
	return e.Message
}
