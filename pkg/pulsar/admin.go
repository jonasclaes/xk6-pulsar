package pulsar

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/grafana/sobek"
	"go.k6.io/k6/js/common"
)

type AdminClientConfig struct {
	ServiceURL string `json:"serviceURL"`
	WebURL     string `json:"webURL"`
	// Tenant and namespace for topic operations; defaults to "public" and "default".
	Tenant    string `json:"tenant"`
	Namespace string `json:"namespace"`
}

type TopicConfig struct {
	Topic             string `json:"topic"`
	NumPartitions     int    `json:"numPartitions"`
	ReplicationFactor int    `json:"replicationFactor"`
}

type TopicInfo struct {
	Topic      string `json:"topic"`
	Partitions int    `json:"partitions"`
}

type AdminClient struct {
	httpClient *http.Client
	webURL     string
	tenant     string
	namespace  string
	cfg        AdminClientConfig
}

// adminClientClass is a constructor for the AdminClient object in JS.
func (p *Pulsar) adminClientClass(call sobek.ConstructorCall) *sobek.Object {
	runtime := p.vu.Runtime()

	if len(call.Arguments) == 0 {
		common.Throw(runtime, ErrNotEnoughArguments)
	}

	var cfg AdminClientConfig
	decodeArgument(runtime, call.Argument(0), &cfg, "admin client config")

	if cfg.ServiceURL == "" {
		common.Throw(runtime, NewPulsarError("serviceURL is required"))
	}

	// Use WebURL if provided; otherwise default to the standard admin port.
	webURL := cfg.WebURL
	if webURL == "" {
		// Replace pulsar:// with http:// and default to port 8080.
		webURL = strings.Replace(cfg.ServiceURL, "pulsar://", "http://", 1)
		webURL = strings.Replace(webURL, ":6650", ":8080", 1)
	}

	tenant := cfg.Tenant
	if tenant == "" {
		tenant = "public"
	}
	namespace := cfg.Namespace
	if namespace == "" {
		namespace = "default"
	}

	adminCli := &AdminClient{
		httpClient: &http.Client{Timeout: 30 * time.Second},
		webURL:     strings.TrimRight(webURL, "/"),
		tenant:     tenant,
		namespace:  namespace,
		cfg:        cfg,
	}

	adminObj := runtime.NewObject()
	if err := adminObj.Set("This", adminCli); err != nil {
		common.Throw(runtime, err)
	}

	// Export methods
	if err := adminObj.Set("createTopic", func(call sobek.FunctionCall) sobek.Value {
		var topicCfg TopicConfig
		if len(call.Arguments) == 0 {
			common.Throw(runtime, ErrNotEnoughArguments)
		}
		decodeArgument(runtime, call.Argument(0), &topicCfg, "topic config")

		if topicCfg.Topic == "" {
			common.Throw(runtime, NewPulsarError("topic name is required"))
		}

		if topicCfg.NumPartitions == 0 {
			topicCfg.NumPartitions = 1
		}
		if topicCfg.ReplicationFactor == 0 {
			topicCfg.ReplicationFactor = 1
		}

		err := adminCli.createTopic(topicCfg)
		if err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := adminObj.Set("deleteTopic", func(call sobek.FunctionCall) sobek.Value {
		if len(call.Arguments) == 0 {
			common.Throw(runtime, ErrNotEnoughArguments)
		}

		topic := call.Argument(0).String()
		if topic == "" {
			common.Throw(runtime, NewPulsarError("topic name is required"))
		}

		err := adminCli.deleteTopic(topic)
		if err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := adminObj.Set("listTopics", func(call sobek.FunctionCall) sobek.Value {
		topics := adminCli.listTopics()
		result := make([]map[string]interface{}, 0, len(topics))
		for _, topic := range topics {
			result = append(result, map[string]interface{}{
				"topic":      topic.Topic,
				"partitions": topic.Partitions,
			})
		}
		return runtime.ToValue(result)
	}); err != nil {
		common.Throw(runtime, err)
	}

	if err := adminObj.Set("close", func(call sobek.FunctionCall) sobek.Value {
		if err := adminCli.close(); err != nil {
			common.Throw(runtime, err)
		}
		return sobek.Undefined()
	}); err != nil {
		common.Throw(runtime, err)
	}

	return adminObj
}

// topicURL returns the REST endpoint path for a fully-qualified topic name or
// a bare topic name that will be scoped to the configured tenant/namespace.
func (ac *AdminClient) topicURL(topic string) string {
	// If the caller already provided a full persistent://… name, use it directly.
	if strings.HasPrefix(topic, "persistent://") || strings.HasPrefix(topic, "non-persistent://") {
		// Strip scheme for the path component expected by the Admin API.
		parts := strings.SplitN(topic, "://", 2)
		scheme := parts[0]
		rest := parts[1] // tenant/namespace/topic
		return fmt.Sprintf("%s/admin/v2/%s/%s", ac.webURL, scheme, rest)
	}
	return fmt.Sprintf("%s/admin/v2/persistent/%s/%s/%s", ac.webURL, ac.tenant, ac.namespace, topic)
}

func (ac *AdminClient) doRequest(method, url string, body io.Reader) (*http.Response, error) {
	req, err := http.NewRequest(method, url, body)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return ac.httpClient.Do(req)
}

func (ac *AdminClient) createTopic(cfg TopicConfig) error {
	url := ac.topicURL(cfg.Topic)

	if cfg.NumPartitions > 1 {
		// Partitioned topic: PUT /admin/v2/persistent/{t}/{ns}/{topic}/partitions
		body := strings.NewReader(fmt.Sprintf("%d", cfg.NumPartitions))
		resp, err := ac.doRequest(http.MethodPut, url+"/partitions", body)
		if err != nil {
			return err
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode >= 300 {
			data, _ := io.ReadAll(resp.Body)
			return fmt.Errorf("create partitioned topic failed (%d): %s", resp.StatusCode, string(data))
		}
		return nil
	}

	// Non-partitioned topic: PUT /admin/v2/persistent/{t}/{ns}/{topic}
	resp, err := ac.doRequest(http.MethodPut, url, nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("create topic failed (%d): %s", resp.StatusCode, string(data))
	}
	return nil
}

func (ac *AdminClient) deleteTopic(topic string) error {
	url := ac.topicURL(topic)
	resp, err := ac.doRequest(http.MethodDelete, url+"?force=false", nil)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		data, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("delete topic failed (%d): %s", resp.StatusCode, string(data))
	}
	return nil
}

func (ac *AdminClient) listTopics() []TopicInfo {
	url := fmt.Sprintf("%s/admin/v2/persistent/%s/%s", ac.webURL, ac.tenant, ac.namespace)
	resp, err := ac.doRequest(http.MethodGet, url, nil)
	if err != nil {
		logger.WithError(err).Error("failed to list topics")
		return []TopicInfo{}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 {
		logger.Errorf("list topics returned HTTP %d", resp.StatusCode)
		return []TopicInfo{}
	}

	var topics []string
	if err := json.NewDecoder(resp.Body).Decode(&topics); err != nil {
		logger.WithError(err).Error("failed to decode topic list")
		return []TopicInfo{}
	}

	result := make([]TopicInfo, 0, len(topics))
	for _, topic := range topics {
		result = append(result, TopicInfo{Topic: topic, Partitions: 1})
	}
	return result
}

func (ac *AdminClient) close() error {
	// HTTP client does not hold persistent resources; nothing to close.
	return nil
}
