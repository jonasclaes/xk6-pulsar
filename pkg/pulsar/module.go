package pulsar

import (
	"crypto/tls"

	"github.com/grafana/sobek"
	"github.com/sirupsen/logrus"
	"go.k6.io/k6/js/common"
	"go.k6.io/k6/js/modules"
	"go.k6.io/k6/lib/netext"
)

// logger is globally used by the Pulsar module.
var logger *logrus.Logger

// init registers the xk6-pulsar module as 'k6/x/pulsar'.
func init() {
	// Initialize the global logger.
	logger = logrus.New()

	// Initialize the TLS versions map.
	TLSVersions = map[string]uint16{
		netext.TLS_1_0: tls.VersionTLS10,
		netext.TLS_1_1: tls.VersionTLS11,
		netext.TLS_1_2: tls.VersionTLS12,
		netext.TLS_1_3: tls.VersionTLS13,
	}

	// Register the module namespace (aka. JS import path).
	modules.Register("k6/x/pulsar", New())
}

type (
	Pulsar struct {
		vu      modules.VU
		metrics pulsarMetrics
		exports *sobek.Object
	}
	RootModule struct{}
	Module     struct {
		*Pulsar
	}
)

var (
	_ modules.Instance = &Module{}
	_ modules.Module   = &RootModule{}
)

// New creates a new instance of the root module.
func New() *RootModule {
	return &RootModule{}
}

// NewModuleInstance creates a new instance of the Pulsar module.
func (*RootModule) NewModuleInstance(virtualUser modules.VU) modules.Instance {
	runtime := virtualUser.Runtime()

	metrics, err := registerMetrics(virtualUser)
	if err != nil {
		common.Throw(virtualUser.Runtime(), err)
	}

	// Create a new Pulsar module.
	moduleInstance := &Module{
		Pulsar: &Pulsar{
			vu:      virtualUser,
			metrics: metrics,
			exports: runtime.NewObject(),
		},
	}

	// Export constants to the JS code.
	moduleInstance.defineConstants()

	mustExport := func(name string, value any) {
		if err := moduleInstance.exports.Set(name, value); err != nil {
			common.Throw(runtime, err)
		}
	}

	// Export the constructors and functions from the Pulsar module to the JS code.
	// The Producer is a constructor and must be called with new, e.g. new Producer(...).
	mustExport("Producer", moduleInstance.producerClass)
	mustExport("Consumer", moduleInstance.consumerClass)
	mustExport("AdminClient", moduleInstance.adminClientClass)

	return moduleInstance
}

// Exports returns the exports of the Pulsar module, which are the functions
// that can be called from the JS code.
func (m *Module) Exports() modules.Exports {
	return modules.Exports{
		Default: m.exports,
	}
}

// defineConstants defines the constants that can be used in the JS code.
// nolint: funlen
func (m *Module) defineConstants() {
	runtime := m.vu.Runtime()
	mustAddProp := func(name string, val any) {
		err := m.exports.DefineDataProperty(
			name, runtime.ToValue(val), sobek.FLAG_FALSE, sobek.FLAG_FALSE, sobek.FLAG_TRUE,
		)
		if err != nil {
			common.Throw(runtime, err)
		}
	}

	// TLS versions
	mustAddProp("TLS_1_0", netext.TLS_1_0)
	mustAddProp("TLS_1_1", netext.TLS_1_1)
	mustAddProp("TLS_1_2", netext.TLS_1_2)
	mustAddProp("TLS_1_3", netext.TLS_1_3)

	// SASL mechanisms
	mustAddProp("SASL_NONE", saslNone)
	mustAddProp("SASL_PLAIN", saslPlain)

	// Schema types
	mustAddProp("SCHEMA_TYPE_STRING", String)
	mustAddProp("SCHEMA_TYPE_BYTES", Bytes)
	mustAddProp("SCHEMA_TYPE_JSON", Json)

	// Message types for routing
	mustAddProp("ROUTING_KEY", routingKey)
	mustAddProp("ROUTING_SINGLE_PARTITION", routingSinglePartition)
	mustAddProp("ROUTING_ROUND_ROBIN", routingRoundRobin)
	mustAddProp("ROUTING_CUSTOM", routingCustom)

	// Element types
	mustAddProp("KEY", string(Key))
	mustAddProp("VALUE", string(Value))

	// Time constants
	mustAddProp("NANOSECOND", int64(1))
	mustAddProp("MICROSECOND", int64(1000))
	mustAddProp("MILLISECOND", int64(1000000))
	mustAddProp("SECOND", int64(1000000000))
	mustAddProp("MINUTE", int64(60 * 1000000000))
	mustAddProp("HOUR", int64(60 * 60 * 1000000000))
}
