package cost

// SetMaxDedupEntriesForTest overrides maxDedupEntries in unit tests so cache
// eviction paths can be exercised deterministically without tens of thousands
// of synthetic fetches.
func (c *Collector) SetMaxDedupEntriesForTest(n int) {
	if n > 0 {
		c.maxDedupEntries = n
	}
}
