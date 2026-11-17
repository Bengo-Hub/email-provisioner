package supportinbound

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// Deduper remembers which Message-IDs were already published, so a crash after publishing but
// before marking the message seen never sends the same message twice.
type Deduper interface {
	// Published reports whether the key was recorded as published.
	Published(ctx context.Context, key string) (bool, error)
	// MarkPublished records the key for the dedupe TTL.
	MarkPublished(ctx context.Context, key string) error
}

// DedupeKey is the stable key for one message: a hash of its Message-ID, or of the account and
// JMAP id when the message has no Message-ID header.
func DedupeKey(messageID, accountID, jmapID string) string {
	src := strings.ToLower(strings.Trim(strings.TrimSpace(messageID), "<>"))
	if src == "" {
		src = "jmap:" + accountID + ":" + jmapID
	}
	sum := sha256.Sum256([]byte(src))
	return hex.EncodeToString(sum[:16])
}

const redisKeyPrefix = "email-provisioner:support-inbound:published:"

// RedisDeduper keeps the published keys in Redis with a TTL.
type RedisDeduper struct {
	rdb redis.UniversalClient
	ttl time.Duration
}

// NewRedisDeduper builds a Redis deduper. ttl defaults to 14 days.
func NewRedisDeduper(rdb redis.UniversalClient, ttl time.Duration) *RedisDeduper {
	if ttl <= 0 {
		ttl = 14 * 24 * time.Hour
	}
	return &RedisDeduper{rdb: rdb, ttl: ttl}
}

// Published implements Deduper.
func (d *RedisDeduper) Published(ctx context.Context, key string) (bool, error) {
	n, err := d.rdb.Exists(ctx, redisKeyPrefix+key).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// MarkPublished implements Deduper.
func (d *RedisDeduper) MarkPublished(ctx context.Context, key string) error {
	return d.rdb.Set(ctx, redisKeyPrefix+key, "1", d.ttl).Err()
}

// MemoryDeduper is an in-process Deduper for tests.
type MemoryDeduper struct {
	mu   sync.Mutex
	keys map[string]time.Time
	ttl  time.Duration
	now  func() time.Time
	// Fail makes every call return an error, to test the reader's handling of a Redis outage.
	Fail bool
}

// NewMemoryDeduper builds an in-memory deduper.
func NewMemoryDeduper(ttl time.Duration) *MemoryDeduper {
	return &MemoryDeduper{keys: map[string]time.Time{}, ttl: ttl, now: time.Now}
}

var errMemoryDeduper = errors.New("memory deduper failure")

// Published implements Deduper.
func (d *MemoryDeduper) Published(_ context.Context, key string) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail {
		return false, errMemoryDeduper
	}
	exp, ok := d.keys[key]
	if !ok {
		return false, nil
	}
	if d.ttl > 0 && d.now().After(exp) {
		delete(d.keys, key)
		return false, nil
	}
	return true, nil
}

// MarkPublished implements Deduper.
func (d *MemoryDeduper) MarkPublished(_ context.Context, key string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Fail {
		return errMemoryDeduper
	}
	d.keys[key] = d.now().Add(d.ttl)
	return nil
}
