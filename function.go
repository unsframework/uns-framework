package function

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"
	"time"

	"github.com/functionkit/function-framework-go/functions"
	"github.com/redis/go-redis/v9"
)

// ── Cache client ─────────────────────────────────────────────────────
// Connects to the shared Valkey/Redis cache on fnkit-network.
// All UNS topic data is written here for other functions to consume.

var (
	cache     *redis.Client
	ctx       = context.Background()
	keyPrefix string
	cacheTTL  time.Duration
)

func init() {
	// Parse cache configuration from environment
	cacheURL := envOrDefault("CACHE_URL", "redis://fnkit-cache:6379")
	keyPrefix = envOrDefault("CACHE_KEY_PREFIX", "uns")

	ttlSeconds, _ := strconv.Atoi(envOrDefault("CACHE_TTL", "0"))
	if ttlSeconds > 0 {
		cacheTTL = time.Duration(ttlSeconds) * time.Second
	}

	// Parse Redis URL
	opts, err := redis.ParseURL(cacheURL)
	if err != nil {
		log.Fatalf("Failed to parse CACHE_URL: %v", err)
	}
	cache = redis.NewClient(opts)

	// Verify cache connection
	if err := cache.Ping(ctx).Err(); err != nil {
		log.Printf("[uns-framework] Warning: cache not reachable at %s: %v", cacheURL, err)
	} else {
		log.Printf("[uns-framework] Connected to cache at %s", cacheURL)
	}

	// Register the UNS monitor function.
	// The wildcard subscription is configured via env vars:
	//   FUNCTION_TARGET=unsMonitor       (registry lookup)
	//   MQTT_SUBSCRIBE_TOPIC=v1.0/#      (actual MQTT subscription)
	//   MQTT_TOPIC_PREFIX=v1.0           (for topic param parsing)
	functions.MQTT("unsMonitor", unsMonitor)
}

// unsMonitor is invoked for every message on v1.0/#.
// It writes the payload to cache, shifts the previous value, and tracks metadata.
//
// Cache key layout:
//
//	uns:topics                          → SET of all discovered topic paths
//	uns:data:<full/topic/path>          → latest payload (raw JSON)
//	uns:prev:<full/topic/path>          → previous payload (raw JSON)
//	uns:meta:<full/topic/path>          → {"last_updated":..., "count":..., "first_seen":...}
func unsMonitor(req *functions.MqttRequest, res functions.MqttResponse) {
	topic := req.Topic
	payload := string(req.Payload)

	dataKey := fmt.Sprintf("%s:data:%s", keyPrefix, topic)
	prevKey := fmt.Sprintf("%s:prev:%s", keyPrefix, topic)
	metaKey := fmt.Sprintf("%s:meta:%s", keyPrefix, topic)
	topicsKey := fmt.Sprintf("%s:topics", keyPrefix)

	// Use a pipeline for atomic batch writes
	pipe := cache.Pipeline()

	// 1. Shift current value → previous value
	currentVal, err := cache.Get(ctx, dataKey).Result()
	if err == nil && currentVal != "" {
		pipe.Set(ctx, prevKey, currentVal, cacheTTL)
	}

	// 2. Write new value
	pipe.Set(ctx, dataKey, payload, cacheTTL)

	// 3. Track topic in the registry set
	pipe.SAdd(ctx, topicsKey, topic)

	// 4. Update metadata
	meta := buildMeta(metaKey)
	metaJSON, _ := json.Marshal(meta)
	pipe.Set(ctx, metaKey, metaJSON, 0) // metadata never expires

	// Execute pipeline
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("[uns-framework] Cache pipeline error for %s: %v", topic, err)
	}

	// No response needed — this is a silent monitor.
	res.End()
}

// ── Metadata ─────────────────────────────────────────────────────────

type topicMeta struct {
	LastUpdated string `json:"last_updated"`
	Count       int64  `json:"count"`
	FirstSeen   string `json:"first_seen"`
}

func buildMeta(metaKey string) topicMeta {
	now := time.Now().UTC().Format(time.RFC3339)

	// Try to read existing metadata
	existing, err := cache.Get(ctx, metaKey).Result()
	if err == nil && existing != "" {
		var meta topicMeta
		if json.Unmarshal([]byte(existing), &meta) == nil {
			meta.LastUpdated = now
			meta.Count++
			return meta
		}
	}

	// First time seeing this topic
	return topicMeta{
		LastUpdated: now,
		Count:       1,
		FirstSeen:   now,
	}
}

// ── Helpers ──────────────────────────────────────────────────────────

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
