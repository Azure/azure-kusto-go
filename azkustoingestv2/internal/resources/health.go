// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package resources

import (
	"net/url"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

const (
	healthBucketCount    = 6
	healthBucketDuration = 10 * time.Second
)

type healthBucket struct {
	period    int64
	successes int64
	total     int64
}

type destinationStats [healthBucketCount]healthBucket

// DestinationHealth stores recent results independently of expiring SAS credentials.
// Blob results are grouped by account hostname; OneLake results by folder URL.
type DestinationHealth struct {
	mu      sync.Mutex
	results map[string]*destinationStats
	now     func() time.Time
}

func NewDestinationHealth() *DestinationHealth {
	return &DestinationHealth{
		results: make(map[string]*destinationStats),
		now:     time.Now,
	}
}

func destinationHealthKey(container *ExtendedContainerInfo) string {
	u, err := url.Parse(container.SasURL)
	if err != nil {
		// An invalid destination must not share health with a valid account/folder.
		return container.UploadMethod.String() + ":" + strings.SplitN(container.SasURL, "?", 2)[0]
	}
	key := strings.ToLower(u.Host)
	if container.UploadMethod == ingestoptions.UploadMethodLake {
		key += strings.TrimRight(u.EscapedPath(), "/")
	}
	return container.UploadMethod.String() + ":" + key
}

func (h *DestinationHealth) report(container *ExtendedContainerInfo, success bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := destinationHealthKey(container)
	stats := h.results[key]
	if stats == nil {
		stats = &destinationStats{}
		h.results[key] = stats
	}
	period := h.now().UnixNano() / int64(healthBucketDuration)
	bucket := &stats[period%healthBucketCount]
	if bucket.period != period {
		*bucket = healthBucket{period: period}
	}
	bucket.total++
	if success {
		bucket.successes++
	}
}

func (s *destinationStats) tier(period int64) int {
	var weightedRate float64
	var weights int64
	for _, bucket := range s {
		age := period - bucket.period
		if bucket.total == 0 || age < 0 || age >= healthBucketCount {
			continue
		}
		weight := healthBucketCount - age
		weightedRate += float64(weight) * float64(bucket.successes) / float64(bucket.total)
		weights += weight
	}
	rank := 1.0
	if weights != 0 {
		rank = weightedRate / float64(weights)
	}
	for tier, threshold := range [...]float64{0.9, 0.7, 0.3, 0} {
		if rank >= threshold {
			return tier
		}
	}
	return 3
}

func (h *DestinationHealth) rank(containers []*ExtendedContainerInfo, turn int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	period := h.now().UnixNano() / int64(healthBucketDuration)
	for key, stats := range h.results {
		recent := false
		for _, bucket := range stats {
			if bucket.total > 0 && period-bucket.period < healthBucketCount {
				recent = true
				break
			}
		}
		if !recent {
			delete(h.results, key)
		}
	}
	tiers := make(map[*ExtendedContainerInfo]int, len(containers))
	for _, container := range containers {
		if stats := h.results[destinationHealthKey(container)]; stats != nil {
			tiers[container] = stats.tier(period)
		}
	}
	sort.SliceStable(containers, func(i, j int) bool {
		return tiers[containers[i]] < tiers[containers[j]]
	})
	for start := 0; start < len(containers); {
		end := start + 1
		for end < len(containers) && tiers[containers[end]] == tiers[containers[start]] {
			end++
		}
		group := containers[start:end]
		offset := int(turn % int64(len(group)))
		if offset < 0 {
			offset += len(group)
		}
		if offset != 0 {
			slices.Reverse(group[:offset])
			slices.Reverse(group[offset:])
			slices.Reverse(group)
		}
		start = end
	}
}
