package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"github.com/functionkit/function-framework-go/functions"

	// Blank-import the function package so init() runs (connects cache)
	function "mqttuns"
)

// envOrDefault returns the env var value or a default.
func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func main() {
	broker := envOrDefault("MQTT_BROKER", "mqtt://localhost:1883")
	topicPrefix := envOrDefault("MQTT_TOPIC_PREFIX", "v1.0")
	qosStr := envOrDefault("MQTT_QOS", "1")
	clientID := envOrDefault("MQTT_CLIENT_ID", "")
	username := envOrDefault("MQTT_USERNAME", "")
	password := envOrDefault("MQTT_PASSWORD", "")
	caPath := envOrDefault("MQTT_CA", "")
	certPath := envOrDefault("MQTT_CERT", "")
	keyPath := envOrDefault("MQTT_KEY", "")
	rejectUnauth := envOrDefault("MQTT_REJECT_UNAUTHORIZED", "true")

	qosInt, _ := strconv.Atoi(qosStr)
	qos := byte(qosInt)

	// Wildcard subscription: v1.0/#
	subscribeTopic := topicPrefix + "/#"

	brokerURL, err := url.Parse(broker)
	if err != nil {
		log.Fatalf("Invalid broker URL %q: %v", broker, err)
	}

	if clientID == "" {
		clientID = fmt.Sprintf("mqttuns-%s", strconv.FormatInt(time.Now().UnixMilli(), 36))
	}

	// TLS config
	var tlsConfig *tls.Config
	if brokerURL.Scheme == "mqtts" || brokerURL.Scheme == "ssl" || brokerURL.Scheme == "tls" {
		tlsConfig = &tls.Config{
			InsecureSkipVerify: rejectUnauth == "false",
		}
		if caPath != "" {
			caCert, err := os.ReadFile(caPath)
			if err != nil {
				log.Fatalf("Failed to read CA cert: %v", err)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(caCert)
			tlsConfig.RootCAs = pool
		}
		if certPath != "" && keyPath != "" {
			cert, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				log.Fatalf("Failed to load client cert: %v", err)
			}
			tlsConfig.Certificates = []tls.Certificate{cert}
		}
	}

	// Convert scheme for autopaho
	serverURL := *brokerURL
	switch brokerURL.Scheme {
	case "mqtt":
		serverURL.Scheme = "tcp"
	case "mqtts", "tls":
		serverURL.Scheme = "ssl"
	}
	if serverURL.Port() == "" {
		switch brokerURL.Scheme {
		case "mqtt":
			serverURL.Host = net.JoinHostPort(serverURL.Hostname(), "1883")
		case "mqtts", "ssl", "tls":
			serverURL.Host = net.JoinHostPort(serverURL.Hostname(), "8883")
		}
	}

	log.Printf("[mqttuns] Starting UNS topic monitor...")
	log.Printf("[mqttuns] Broker: %s", broker)
	log.Printf("[mqttuns] Subscribe topic: %s", subscribeTopic)

	// The handler — directly call the exported UnsMonitor from function.go
	userFunction := function.UnsMonitor

	messageHandler := func(pub *paho.Publish) {
		// Skip response topics
		if strings.HasSuffix(pub.Topic, "/response") {
			return
		}

		req := buildRequest(pub, topicPrefix)
		res := &noopResponse{}

		log.Printf("[mqttuns] %s (%d bytes)", pub.Topic, len(pub.Payload))

		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[mqttuns] Function panic: %v", r)
				}
			}()
			userFunction(req, res)
		}()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		sig := <-sigCh
		log.Printf("[mqttuns] Received signal: %v", sig)
		cancel()
	}()

	cliCfg := autopaho.ClientConfig{
		BrokerUrls: []*url.URL{&serverURL},
		KeepAlive:  30,
		OnConnectionUp: func(connCm *autopaho.ConnectionManager, connAck *paho.Connack) {
			log.Printf("[mqttuns] Connected to %s (client: %s)", broker, clientID)

			subCtx, subCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer subCancel()

			_, err := connCm.Subscribe(subCtx, &paho.Subscribe{
				Subscriptions: []paho.SubscribeOptions{
					{Topic: subscribeTopic, QoS: qos},
				},
			})
			if err != nil {
				log.Printf("[mqttuns] Subscribe error: %v", err)
				return
			}
			log.Printf("[mqttuns] Subscribed to %s (QoS %d)", subscribeTopic, qos)
			log.Printf("[mqttuns] UNS monitor active — caching topics to Valkey")
		},
		OnConnectError: func(err error) {
			log.Printf("[mqttuns] Connection error: %v", err)
		},
		ClientConfig: paho.ClientConfig{
			ClientID: clientID,
			Router:   paho.NewSingleHandlerRouter(messageHandler),
		},
	}

	if tlsConfig != nil {
		cliCfg.TlsCfg = tlsConfig
	}
	if username != "" {
		cliCfg.ConnectUsername = username
		cliCfg.ConnectPassword = []byte(password)
	}

	cm, err := autopaho.NewConnection(ctx, cliCfg)
	if err != nil {
		log.Fatalf("Failed to create MQTT connection: %v", err)
	}

	if err := cm.AwaitConnection(ctx); err != nil {
		log.Fatalf("Failed to connect to MQTT broker: %v", err)
	}

	// Block until context cancelled
	<-ctx.Done()

	log.Printf("[mqttuns] Shutting down...")
	disconnectCtx, disconnectCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer disconnectCancel()

	_, _ = cm.Unsubscribe(disconnectCtx, &paho.Unsubscribe{
		Topics: []string{subscribeTopic},
	})
	_ = cm.Disconnect(disconnectCtx)
	log.Printf("[mqttuns] Disconnected")
}

// buildRequest constructs an MqttRequest from a paho Publish message.
func buildRequest(pub *paho.Publish, topicPrefix string) *functions.MqttRequest {
	properties := make(map[string]string)
	if pub.Properties != nil {
		for _, up := range pub.Properties.User {
			properties[up.Key] = up.Value
		}
	}

	params := make(map[string]string)
	prefix := topicPrefix + "/"
	if strings.HasPrefix(pub.Topic, prefix) {
		remainder := pub.Topic[len(prefix):]
		segments := strings.Split(remainder, "/")
		for i, seg := range segments {
			params[strconv.Itoa(i)] = seg
		}
	}

	var correlationData []byte
	var responseTopic string
	var contentType string
	if pub.Properties != nil {
		if pub.Properties.CorrelationData != nil {
			correlationData = make([]byte, len(pub.Properties.CorrelationData))
			copy(correlationData, pub.Properties.CorrelationData)
		}
		responseTopic = pub.Properties.ResponseTopic
		contentType = pub.Properties.ContentType
	}

	var body interface{}
	if err := json.Unmarshal(pub.Payload, &body); err != nil {
		body = string(pub.Payload)
	}

	ts := strconv.FormatInt(time.Now().UnixMilli(), 36)
	rn := strconv.FormatInt(rand.Int63(), 36)
	if len(ts) > 6 {
		ts = ts[len(ts)-6:]
	}
	if len(rn) > 6 {
		rn = rn[:6]
	}

	return &functions.MqttRequest{
		Topic:           pub.Topic,
		Payload:         pub.Payload,
		Body:            body,
		Params:          params,
		Properties:      properties,
		Headers:         properties,
		CorrelationData: correlationData,
		ResponseTopic:   responseTopic,
		ContentType:     contentType,
		MessageID:       pub.PacketID,
		QoS:             pub.QoS,
		Retain:          pub.Retain,
		ExecutionID:     ts + rn,
	}
}

// noopResponse implements functions.MqttResponse — no replies needed.
type noopResponse struct{}

func (r *noopResponse) Send(data interface{})                         {}
func (r *noopResponse) JSON(obj interface{})                          {}
func (r *noopResponse) Status(code int) functions.MqttResponse        { return r }
func (r *noopResponse) Set(key, value string) functions.MqttResponse  { return r }
func (r *noopResponse) End()                                          {}
