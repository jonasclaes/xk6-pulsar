package pulsar

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/grafana/sobek"
	"github.com/hamba/avro/v2"
	"go.k6.io/k6/js/common"
)

// OAuth2Config holds the parameters for OAuth2 client-credentials authentication.
// Param names match the pulsar-client-go auth package constants.
type OAuth2Config struct {
	// IssuerURL is the token endpoint base URL (e.g. https://accounts.example.com).
	IssuerURL string `json:"issuerUrl"`
	// Audience is the intended audience / resource server (e.g. the Pulsar cluster URL).
	Audience string `json:"audience"`
	// PrivateKey is the path to a service-account key file (client_credentials flow).
	PrivateKey string `json:"privateKey"`
	// ClientID overrides the client_id from the key file when set.
	ClientID string `json:"clientId"`
	// Scope is a space-separated list of additional scopes to request.
	Scope string `json:"scope"`
}

type ProducerConfig struct {
	ServiceURL         string               `json:"serviceURL"`
	Topic              string               `json:"topic"`
	Name               string               `json:"name"`
	CompressionType    string               `json:"compressionType"`
	MaxPendingMessages int                  `json:"maxPendingMessages"`
	BatchingDelayMs    int                  `json:"batchingDelayMs"`
	OAuth2             OAuth2Config         `json:"oauth2"`
	Schema             ProducerSchemaConfig `json:"schema"`
	LogLevel           string               `json:"logLevel"`
}

type ProducerSchemaConfig struct {
	Type       string            `json:"type"`
	Definition string            `json:"definition"`
	Properties map[string]string `json:"properties"`
}

type Producer struct {
	client         pulsar.Client
	producer       pulsar.Producer
	cfg            ProducerConfig
	schemaRegistry *SchemaRegistry
}

type Message struct {
	Properties map[string]string `json:"properties"`
	Data       any               `json:"data"`
}

type ProduceConfig struct {
	Messages []Message `json:"messages"`
}

// SchemaInfo represents Pulsar schema metadata from the Schema Registry
type SchemaInfo struct {
	Name       string            `json:"name"`
	Type       string            `json:"type"`
	Schema     string            `json:"schema"`
	Version    int               `json:"version"`
	SchemaID   []byte            `json:"schemaId"`
	Properties map[string]string `json:"properties"`
}

// SchemaRegistry fetches and caches schemas from the Pulsar Schema Registry
type SchemaRegistry struct {
	adminURL   string
	httpClient *http.Client
	schemas    map[string]*SchemaInfo // Cached schemas by topic
}

// NewSchemaRegistry creates a registry client pointing to the admin API
func NewSchemaRegistry(serviceURL string) *SchemaRegistry {
	// Convert pulsar:// URL to http:// for admin API
	adminURL := strings.Replace(serviceURL, "pulsar://", "http://", 1)
	// Replace port 6650 with 8080 if present
	adminURL = strings.Replace(adminURL, ":6650", ":8080", 1)

	return &SchemaRegistry{
		adminURL:   adminURL,
		httpClient: &http.Client{Timeout: 10 * time.Second},
		schemas:    make(map[string]*SchemaInfo),
	}
}

// GetSchema fetches the latest schema for a topic
func (sr *SchemaRegistry) GetSchema(ctx context.Context, topic string) (*SchemaInfo, error) {
	// Check cache first
	if cached, ok := sr.schemas[topic]; ok {
		return cached, nil
	}

	// Strip partition suffix if present (e.g., "topic-partition-2" -> "topic")
	// Schemas are defined on base topics, not individual partitions
	baseTopic := topic
	if idx := strings.LastIndex(baseTopic, "-partition-"); idx != -1 {
		baseTopic = baseTopic[:idx]
	}

	// Parse topic to extract tenant/namespace/topic
	// Topic format: "persistent://tenant/namespace/topic" or just "namespace/topic"
	var topicParts []string
	if strings.Contains(baseTopic, "persistent://") {
		parts := strings.TrimPrefix(baseTopic, "persistent://")
		topicParts = strings.Split(parts, "/")
	} else if strings.Contains(baseTopic, "transient://") {
		parts := strings.TrimPrefix(baseTopic, "transient://")
		topicParts = strings.Split(parts, "/")
	} else {
		// Assume format: "tenant/namespace/topic" or "topic"
		topicParts = strings.Split(baseTopic, "/")
	}

	// Build schema registry URL
	var schemaURL string
	if len(topicParts) >= 3 {
		// Format: tenant/namespace/topic
		tenant := topicParts[0]
		namespace := topicParts[1]
		topicName := strings.Join(topicParts[2:], "/")
		schemaURL = fmt.Sprintf("%s/admin/v2/schemas/persistent/%s/%s/%s/latest",
			sr.adminURL, tenant, namespace, topicName)
	} else if len(topicParts) == 2 {
		// Format: namespace/topic (assume public tenant)
		namespace := topicParts[0]
		topicName := topicParts[1]
		schemaURL = fmt.Sprintf("%s/admin/v2/schemas/persistent/public/%s/%s/latest",
			sr.adminURL, namespace, topicName)
	} else {
		// Just topic name (assume public/default)
		topicName := topicParts[0]
		schemaURL = fmt.Sprintf("%s/admin/v2/schemas/persistent/public/default/%s/latest",
			sr.adminURL, topicName)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, schemaURL, nil)
	if err != nil {
		return nil, err
	}

	resp, err := sr.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch schema: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("schema registry returned %d: %s", resp.StatusCode, string(body))
	}

	var schemaInfo SchemaInfo
	if err := json.NewDecoder(resp.Body).Decode(&schemaInfo); err != nil {
		return nil, fmt.Errorf("failed to parse schema: %w", err)
	}

	// Cache the schema
	sr.schemas[topic] = &schemaInfo
	return &schemaInfo, nil
}

// EncodeMessage encodes a JSON message using the Avro schema
func EncodeMessage(schemaInfo *SchemaInfo, data any) ([]byte, error) {
	// Parse the schema string as Avro
	schema, err := avro.Parse(schemaInfo.Schema)
	if err != nil {
		return nil, fmt.Errorf("failed to parse avro schema: %w", err)
	}

	// Convert data to map if it's JSON string
	var jsonData any
	switch v := data.(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &jsonData); err != nil {
			return nil, fmt.Errorf("failed to parse JSON data: %w", err)
		}
	case []byte:
		if err := json.Unmarshal(v, &jsonData); err != nil {
			return nil, fmt.Errorf("failed to parse JSON data: %w", err)
		}
	default:
		jsonData = data
	}

	// Encode to Avro bytes using the parsed schema
	encoded, err := avro.Marshal(schema, jsonData)
	if err != nil {
		return nil, fmt.Errorf("failed to encode message with avro: %w", err)
	}

	return encoded, nil
}

// producerClass is a constructor for the Producer object in JS.
func (p *Pulsar) producerClass(call sobek.ConstructorCall) *sobek.Object {
	runtime := p.vu.Runtime()

	if len(call.Arguments) == 0 {
		common.Throw(runtime, ErrNotEnoughArguments)
	}

	var cfg ProducerConfig
	decodeArgument(runtime, call.Argument(0), &cfg, "producer config")

	if cfg.ServiceURL == "" {
		common.Throw(runtime, NewPulsarError("serviceURL is required"))
	}
	if cfg.Topic == "" {
		common.Throw(runtime, NewPulsarError("topic is required"))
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

	// Determine compression type
	var compressionType pulsar.CompressionType
	switch cfg.CompressionType {
	case "lz4":
		compressionType = pulsar.LZ4
	case "zstd":
		compressionType = pulsar.ZSTD
	case "snappy":
		compressionType = pulsar.SNAPPY
	default:
		compressionType = pulsar.NoCompression
	}

	// Create producer
	producerOpts := pulsar.ProducerOptions{
		Topic:                   cfg.Topic,
		Name:                    cfg.Name,
		CompressionType:         compressionType,
		MaxPendingMessages:      cfg.MaxPendingMessages,
		BatchingMaxPublishDelay: time.Duration(cfg.BatchingDelayMs) * time.Millisecond,
	}

	// Attach schema only when explicitly configured.
	// If no schema is configured, we send raw payload bytes.
	schemaRegistry := NewSchemaRegistry(cfg.ServiceURL)
	if cfg.Schema.Type != "" && cfg.Schema.Definition != "" {
		schemaType, mapErr := toPulsarSchemaType(cfg.Schema.Type)
		if mapErr != nil {
			client.Close()
			common.Throw(runtime, mapErr)
		}

		pulsarSchema, schemaErr := pulsar.NewSchema(schemaType, []byte(cfg.Schema.Definition), cfg.Schema.Properties)
		if schemaErr != nil {
			client.Close()
			common.Throw(runtime, schemaErr)
		}
		producerOpts.Schema = pulsarSchema
	}

	producer, err := client.CreateProducer(producerOpts)
	if err != nil {
		client.Close()
		common.Throw(runtime, err)
	}

	prod := &Producer{
		client:         client,
		producer:       producer,
		cfg:            cfg,
		schemaRegistry: schemaRegistry,
	}

	prodObj := runtime.NewObject()
	if err := prodObj.Set("This", prod); err != nil {
		common.Throw(runtime, err)
	}

	// Export methods
	if err := prodObj.Set("produce", func(call sobek.FunctionCall) sobek.Value {
		var config ProduceConfig
		if len(call.Arguments) == 0 {
			common.Throw(runtime, ErrNotEnoughArguments)
		}
		decodeArgument(runtime, call.Argument(0), &config, "produce config")

		for _, msg := range config.Messages {
			err := prod.produce(msg)
			if err != nil {
				common.Throw(runtime, err)
			}
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := prodObj.Set("close", func(call sobek.FunctionCall) sobek.Value {
		if err := prod.close(); err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	return prodObj
}

func (prod *Producer) produce(msg Message) error {
	ctx := context.Background()

	payload, err := toPayloadBytes(msg.Data)
	if err != nil {
		return err
	}

	message := &pulsar.ProducerMessage{
		Properties: msg.Properties,
	}

	// Use schema path only when schema is explicitly configured.
	if prod.cfg.Schema.Type != "" && prod.cfg.Schema.Definition != "" {
		message.Value = msg.Data
	} else {
		message.Payload = payload
	}

	_, err = prod.producer.Send(ctx, message)

	return err
}

func toPayloadBytes(data any) ([]byte, error) {
	switch v := data.(type) {
	case string:
		return []byte(v), nil
	case []byte:
		return v, nil
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return nil, NewPulsarError(fmt.Sprintf("failed to marshal message data to payload: %v", err))
		}
		return b, nil
	}
}

func (prod *Producer) close() error {
	if prod.producer != nil {
		prod.producer.Close()
	}
	if prod.client != nil {
		prod.client.Close()
	}
	return nil
}

func toPulsarSchemaType(schemaType string) (pulsar.SchemaType, error) {
	switch strings.ToUpper(schemaType) {
	case "AVRO":
		return pulsar.AVRO, nil
	case "JSON":
		return pulsar.JSON, nil
	case "PROTOBUF":
		return pulsar.PROTOBUF, nil
	default:
		return 0, NewPulsarError(fmt.Sprintf("unsupported schema type: %s", schemaType))
	}
}

// oauth2Params converts an OAuth2Config into the string map expected by
// pulsar.NewAuthenticationOAuth2 / the pulsar-client-go auth package.
func oauth2Params(cfg OAuth2Config) map[string]string {
	params := map[string]string{
		"type":      "client_credentials",
		"issuerUrl": cfg.IssuerURL,
		"audience":  cfg.Audience,
	}
	if cfg.PrivateKey != "" {
		params["privateKey"] = cfg.PrivateKey
	}
	if cfg.ClientID != "" {
		params["clientId"] = cfg.ClientID
	}
	if cfg.Scope != "" {
		params["scope"] = cfg.Scope
	}
	return params
}
