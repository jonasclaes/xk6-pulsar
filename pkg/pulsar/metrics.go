package pulsar

import (
	"go.k6.io/k6/js/modules"
	"go.k6.io/k6/metrics"
)

type pulsarMetrics struct {
	producedMessages *metrics.Metric
	consumedMessages *metrics.Metric
	producerErrors   *metrics.Metric
	consumerErrors   *metrics.Metric
}

func registerMetrics(vu modules.VU) (pulsarMetrics, error) {
	registry := vu.InitEnv().Registry
	m := pulsarMetrics{}
	var err error

	m.producedMessages, err = registry.NewMetric("pulsar_produced_messages", metrics.Counter)
	if err != nil {
		return m, err
	}

	m.consumedMessages, err = registry.NewMetric("pulsar_consumed_messages", metrics.Counter)
	if err != nil {
		return m, err
	}

	m.producerErrors, err = registry.NewMetric("pulsar_producer_errors", metrics.Counter)
	if err != nil {
		return m, err
	}

	m.consumerErrors, err = registry.NewMetric("pulsar_consumer_errors", metrics.Counter)
	if err != nil {
		return m, err
	}

	return m, nil
}
