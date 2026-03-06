# uns-framework — UNS Topic Monitor

A single fnkit Go MQTT function that monitors the entire [UNS Framework](https://www.unsframework.com) namespace and caches all topic data in the shared Valkey cache.

## How It Works

```
MQTT Broker (v1.0/#)
    │
    │  wildcard subscription via function-framework-go
    │  MQTT_TOPIC_PREFIX=v1.0  FUNCTION_TARGET=#
    │
    ▼
┌──────────────────────────────┐
│  uns-framework                     │
│  Receives every message on   │
│  v1.0/# and writes to cache │
│                              │
│  For each message:           │
│  1. Shift current → prev    │
│  2. Write new value          │
│  3. Track topic in registry  │
│  4. Update metadata          │
└──────────────┬───────────────┘
               │
               ▼
      fnkit-cache (Valkey)
```

## Cache Key Layout

| Key Pattern        | Type   | Description                               |
| ------------------ | ------ | ----------------------------------------- |
| `uns:topics`       | SET    | All discovered topic paths                |
| `uns:data:<topic>` | STRING | Latest payload (raw JSON)                 |
| `uns:prev:<topic>` | STRING | Previous payload (raw JSON)               |
| `uns:meta:<topic>` | STRING | `{"last_updated", "count", "first_seen"}` |

## Quick Start

```bash
# Ensure fnkit-network and cache are running
docker network create fnkit-network 2>/dev/null || true
fnkit cache start

# Build and start
docker compose up -d

# Check logs
docker logs -f uns-framework
```

## Querying the Cache

From any function on fnkit-network, or via CLI:

```bash
# List all discovered UNS topics
docker exec fnkit-cache valkey-cli SMEMBERS uns:topics

# Get latest value for a topic
docker exec fnkit-cache valkey-cli GET "uns:data:v1.0/enterprise/site1/area1/line1/temperature"

# Get previous value (change detection)
docker exec fnkit-cache valkey-cli GET "uns:prev:v1.0/enterprise/site1/area1/line1/temperature"

# Get metadata (count, timestamps)
docker exec fnkit-cache valkey-cli GET "uns:meta:v1.0/enterprise/site1/area1/line1/temperature"
```

From a Go function:

```go
import "github.com/redis/go-redis/v9"

rdb := redis.NewClient(&redis.Options{Addr: "fnkit-cache:6379"})

// All topics
topics, _ := rdb.SMembers(ctx, "uns:topics").Result()

// Latest value
val, _ := rdb.Get(ctx, "uns:data:v1.0/enterprise/site1/area1/line1/temperature").Result()

// Previous value
prev, _ := rdb.Get(ctx, "uns:prev:v1.0/enterprise/site1/area1/line1/temperature").Result()
```

## Configuration

All configuration via environment variables (see `.env.example`):

| Variable                   | Default                        | Description                                |
| -------------------------- | ------------------------------ | ------------------------------------------ |
| `MQTT_BROKER`              | `mqtts://mqtt.maxbain.es:8883` | MQTT broker URL                            |
| `FUNCTION_TARGET`          | `#`                            | Wildcard — catches all topics under prefix |
| `MQTT_TOPIC_PREFIX`        | `v1.0`                         | UNS namespace version prefix               |
| `MQTT_QOS`                 | `1`                            | At least once delivery                     |
| `CACHE_URL`                | `redis://fnkit-cache:6379`     | Valkey/Redis connection                    |
| `CACHE_KEY_PREFIX`         | `uns`                          | Prefix for all cache keys                  |
| `CACHE_TTL`                | `0`                            | TTL in seconds (0 = no expiry)             |
| `MQTT_REJECT_UNAUTHORIZED` | `false`                        | Set to `false` for self-signed certs       |

## UNS Framework

The [Unified Namespace (UNS) Framework](https://www.unsframework.com) organises enterprise data in a hierarchical MQTT topic structure following ISA-95:

```
v1.0/enterprise/site/area/line/cell/...
```

By subscribing to `v1.0/#`, this function captures the entire namespace and makes it queryable via the shared cache.

## Built With

- [fnkit](https://github.com/maxbaines/fnkit) — scaffolded with `fnkit go-mqtt uns-framework`
- [function-framework-go](https://github.com/functionkit/function-framework-go) — MQTT function framework
- [go-redis](https://github.com/redis/go-redis) — Valkey/Redis client
