package pulsar

import (
	"encoding/json"
	"errors"
	"strings"

	plog "github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/grafana/sobek"
	"github.com/sirupsen/logrus"
	"go.k6.io/k6/js/common"
)

const (
	// SASL mechanisms
	saslNone  = "none"
	saslPlain = "plain"

	// Schema types
	String = "string"
	Bytes  = "bytes"
	Json   = "json"

	// Routing types
	routingKey             = "routing_key"
	routingSinglePartition = "routing_single_partition"
	routingRoundRobin      = "routing_round_robin"
	routingCustom          = "routing_custom"

	// Element types
	Key   = "key"
	Value = "value"
)

var (
	// Common errors
	ErrNotEnoughArguments = errors.New("not enough arguments")
	ErrInvalidSchemaType  = errors.New("invalid schema type")
)

// decodeArgument decodes a Sobek value into a Go struct, respecting json struct tags.
// It marshals the JS value to JSON first, then unmarshals into the target struct.
func decodeArgument(runtime *sobek.Runtime, val sobek.Value, target any, fieldName string) {
	// Export the Sobek value to a plain Go interface{} first, then
	// round-trip through JSON so that json struct tags are honoured.
	raw := val.Export()
	b, err := json.Marshal(raw)
	if err != nil {
		common.Throw(runtime, err)
	}
	if err := json.Unmarshal(b, target); err != nil {
		common.Throw(runtime, err)
	}
}

// clientLogger builds a Pulsar client logger that suppresses the chatty
// connection/discovery messages the client emits at info/debug level by
// default. Only warnings and errors are surfaced. The level can be overridden
// per client via the optional logLevel config field ("debug", "info", "warn",
// "error"); an empty value defaults to "warn".
func clientLogger(logLevel string) plog.Logger {
	l := logrus.New()

	level := logrus.WarnLevel
	switch strings.ToLower(strings.TrimSpace(logLevel)) {
	case "debug":
		level = logrus.DebugLevel
	case "info":
		level = logrus.InfoLevel
	case "warn", "warning", "":
		level = logrus.WarnLevel
	case "error":
		level = logrus.ErrorLevel
	}
	l.SetLevel(level)

	return plog.NewLoggerWithLogrus(l)
}
