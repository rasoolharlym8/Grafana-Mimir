package queryrange

import (
	"fmt"
)

// CacheKey generates a cache key for a query-range request.
// It incorporates the tenant ID, a hash representing the tenant's current
// shuffle‑sharding configuration (shardHash), and the query string itself.
// Including the shardHash ensures that cache entries are isolated per
// shard configuration, preventing collisions during tenant rebalance.
func CacheKey(tenantID string, shardHash uint64, query string) string {
	// The format is: <tenantID>:<shardHash>:<query>
	// Using %x for shardHash provides a compact hexadecimal representation.
	return fmt.Sprintf("%s:%x:%s", tenantID, shardHash, query)
}