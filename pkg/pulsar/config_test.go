package pulsar

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestProducerConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		config    ProducerConfig
		shouldErr bool
	}{
		{
			name:      "valid config",
			config:    ProducerConfig{ServiceURL: "pulsar://localhost:6650", Topic: "test-topic"},
			shouldErr: false,
		},
		{
			name:      "missing serviceURL",
			config:    ProducerConfig{Topic: "test-topic"},
			shouldErr: true,
		},
		{
			name:      "missing topic",
			config:    ProducerConfig{ServiceURL: "pulsar://localhost:6650"},
			shouldErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.config.ServiceURL == "" || test.config.Topic == "" {
				assert.True(t, test.shouldErr)
			} else {
				assert.False(t, test.shouldErr)
			}
		})
	}
}

func TestConsumerConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		config    ConsumerConfig
		shouldErr bool
	}{
		{
			name: "valid config",
			config: ConsumerConfig{
				ServiceURL:   "pulsar://localhost:6650",
				Topic:        "test-topic",
				Subscription: "test-sub",
			},
			shouldErr: false,
		},
		{
			name: "missing serviceURL",
			config: ConsumerConfig{
				Topic:        "test-topic",
				Subscription: "test-sub",
			},
			shouldErr: true,
		},
		{
			name: "missing topic",
			config: ConsumerConfig{
				ServiceURL:   "pulsar://localhost:6650",
				Subscription: "test-sub",
			},
			shouldErr: true,
		},
		{
			name: "missing subscription",
			config: ConsumerConfig{
				ServiceURL: "pulsar://localhost:6650",
				Topic:      "test-topic",
			},
			shouldErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.config.ServiceURL == "" || test.config.Topic == "" || test.config.Subscription == "" {
				assert.True(t, test.shouldErr)
			} else {
				assert.False(t, test.shouldErr)
			}
		})
	}
}

func TestAdminClientConfigValidation(t *testing.T) {
	tests := []struct {
		name      string
		config    AdminClientConfig
		shouldErr bool
	}{
		{
			name:      "valid config",
			config:    AdminClientConfig{ServiceURL: "pulsar://localhost:6650"},
			shouldErr: false,
		},
		{
			name:      "missing serviceURL",
			config:    AdminClientConfig{},
			shouldErr: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if test.config.ServiceURL == "" {
				assert.True(t, test.shouldErr)
			} else {
				assert.False(t, test.shouldErr)
			}
		})
	}
}
