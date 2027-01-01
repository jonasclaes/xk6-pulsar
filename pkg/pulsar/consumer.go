package pulsar

import (
	"context"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/grafana/sobek"
	"go.k6.io/k6/js/common"
)

type ConsumerConfig struct {
	ServiceURL      string       `json:"serviceURL"`
	Topic           string       `json:"topic"`
	Subscription    string       `json:"subscription"`
	Type            string       `json:"type"`
	InitialPosition string       `json:"initialPosition"`
	OAuth2          OAuth2Config `json:"oauth2"`
	LogLevel        string       `json:"logLevel"`
}

type Consumer struct {
	client   pulsar.Client
	consumer pulsar.Consumer
	cfg      ConsumerConfig
}

type ConsumedMessage struct {
	Key         string            `json:"key"`
	Value       string            `json:"value"`
	Topic       string            `json:"topic"`
	Properties  map[string]string `json:"properties"`
	PublishTime int64             `json:"publishTime"`
	EventTime   int64             `json:"eventTime"`
}

type ConsumeConfig struct {
	MaxMessages int   `json:"maxMessages"`
	TimeoutMs   int64 `json:"timeoutMs"`
}

// consumerClass is a constructor for the Consumer object in JS.
func (p *Pulsar) consumerClass(call sobek.ConstructorCall) *sobek.Object {
	runtime := p.vu.Runtime()

	if len(call.Arguments) == 0 {
		common.Throw(runtime, ErrNotEnoughArguments)
	}

	var cfg ConsumerConfig
	decodeArgument(runtime, call.Argument(0), &cfg, "consumer config")

	if cfg.ServiceURL == "" {
		common.Throw(runtime, NewPulsarError("serviceURL is required"))
	}
	if cfg.Topic == "" {
		common.Throw(runtime, NewPulsarError("topic is required"))
	}
	if cfg.Subscription == "" {
		common.Throw(runtime, NewPulsarError("subscription is required"))
	}

	// Create Pulsar client
	clientOpts := pulsar.ClientOptions{
		URL:               cfg.ServiceURL,
		OperationTimeout:  30 * time.Second,
		ConnectionTimeout: 30 * time.Second,
		Logger:            clientLogger(cfg.LogLevel),
	}
	if cfg.OAuth2.IssuerURL != "" {
		auth := pulsar.NewAuthenticationOAuth2(oauth2Params(cfg.OAuth2))
		clientOpts.Authentication = auth
	}
	client, err := pulsar.NewClient(clientOpts)
	if err != nil {
		common.Throw(runtime, err)
	}

	// Determine consumer type
	var consumerType pulsar.SubscriptionType
	switch cfg.Type {
	case "shared":
		consumerType = pulsar.Shared
	case "failover":
		consumerType = pulsar.Failover
	case "key_shared":
		consumerType = pulsar.KeyShared
	default:
		consumerType = pulsar.Exclusive
	}

	// Determine initial position
	var initialPos pulsar.SubscriptionInitialPosition
	switch cfg.InitialPosition {
	case "earliest":
		initialPos = pulsar.SubscriptionPositionEarliest
	default:
		initialPos = pulsar.SubscriptionPositionLatest
	}

	// Create consumer
	consumer, err := client.Subscribe(pulsar.ConsumerOptions{
		Topic:                       cfg.Topic,
		SubscriptionName:            cfg.Subscription,
		Type:                        consumerType,
		SubscriptionInitialPosition: initialPos,
		SubscriptionMode:            pulsar.NonDurable,
	})
	if err != nil {
		client.Close()
		common.Throw(runtime, err)
	}

	cons := &Consumer{
		client:   client,
		consumer: consumer,
		cfg:      cfg,
	}

	consObj := runtime.NewObject()
	if err := consObj.Set("This", cons); err != nil {
		common.Throw(runtime, err)
	}

	// Export methods
	if err := consObj.Set("consume", func(call sobek.FunctionCall) sobek.Value {
		var config ConsumeConfig
		if len(call.Arguments) > 0 {
			decodeArgument(runtime, call.Argument(0), &config, "consume config")
		}

		if config.MaxMessages == 0 {
			config.MaxMessages = 1
		}
		if config.TimeoutMs == 0 {
			config.TimeoutMs = 1000
		}

		messages := cons.consume(config)
		result := make([]map[string]any, 0, len(messages))
		for _, msg := range messages {
			result = append(result, map[string]any{
				"key":         msg.Key,
				"value":       msg.Value,
				"topic":       msg.Topic,
				"properties":  msg.Properties,
				"publishTime": msg.PublishTime,
				"eventTime":   msg.EventTime,
			})
		}
		return runtime.ToValue(result)
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := consObj.Set("close", func(call sobek.FunctionCall) sobek.Value {
		if err := cons.close(); err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := consObj.Set("unsubscribe", func(call sobek.FunctionCall) sobek.Value {
		if err := cons.unsubscribe(); err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	return consObj
}

func (cons *Consumer) consume(cfg ConsumeConfig) []ConsumedMessage {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		time.Duration(cfg.TimeoutMs)*time.Millisecond,
	)
	defer cancel()

	var messages []ConsumedMessage
	for i := 0; i < cfg.MaxMessages; i++ {
		msg, err := cons.consumer.Receive(ctx)
		if err != nil {
			break
		}

		messages = append(messages, ConsumedMessage{
			Key:         msg.Key(),
			Value:       string(msg.Payload()),
			Topic:       msg.Topic(),
			Properties:  msg.Properties(),
			PublishTime: msg.PublishTime().UnixMilli(),
			EventTime:   eventTimeMillis(msg.EventTime()),
		})

		// Acknowledge the message
		if err := cons.consumer.Ack(msg); err != nil {
			logger.WithError(err).Warn("failed to acknowledge message")
		}
	}

	return messages
}

func (cons *Consumer) close() error {
	if cons.consumer != nil {
		cons.consumer.Close()
	}
	if cons.client != nil {
		cons.client.Close()
	}
	return nil
}

// unsubscribe deletes the subscription from the broker and then releases the
// underlying consumer and client. Unlike close(), this does not leave the
// subscription lingering on the topic after the test finishes.
//
// UnsubscribeForce is used rather than Unsubscribe because shared subscriptions
// reject a plain unsubscribe ("shared consumer attempting to unsubscribe");
// the force variant disconnects any still-connected consumers and removes the
// subscription, which is the desired cleanup behaviour at end of test.
func (cons *Consumer) unsubscribe() error {
	var unsubErr error
	if cons.consumer != nil {
		unsubErr = cons.consumer.UnsubscribeForce()
		cons.consumer.Close()
	}
	if cons.client != nil {
		cons.client.Close()
	}
	return unsubErr
}

// eventTimeMillis converts a Pulsar message event time to epoch milliseconds,
// returning 0 when the event time is unset (the zero value).
func eventTimeMillis(t time.Time) int64 {
	if t.IsZero() || t.UnixMilli() < 0 {
		return 0
	}
	return t.UnixMilli()
}
