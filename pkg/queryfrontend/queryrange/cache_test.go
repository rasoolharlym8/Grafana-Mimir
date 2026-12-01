package queryrange

import (
	"testing"
)

func TestCacheKeyShardVariation(t *testing.T) {
	tenantID := "tenant-123"
	query := "rate(http_requests_total[5m])"

	// Same shard hash should produce identical keys.
	key1 := CacheKey(tenantID, 0xdeadbeef, query)
	key2 := CacheKey(tenantID, 0xdeadbeef, query)
	if key1 != key2 {
		t.Fatalf("expected identical cache keys for same shard hash, got %s and %s", key1, key2)
	}

	// Different shard hashes should produce different keys.
	key3 := CacheKey(tenantID, 0xdeadbeef, query)
	key4 := CacheKey(tenantID, 0xcafebabe, query)
	if key3 == key4 {
		t.Fatalf("expected different cache keys for different shard hashes, got %s and %s", key3, key4)
	}
}