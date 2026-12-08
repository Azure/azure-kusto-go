// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package resources

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestRankedDestinationsPreferHealthTiers(t *testing.T) {
	now := time.Unix(600, 0)
	health := NewDestinationHealth()
	health.now = func() time.Time { return now }
	var containers []*ExtendedContainerInfo
	for i, successes := range []int{1, 5, 8, 10} {
		container := &ExtendedContainerInfo{
			SasURL:       fmt.Sprintf("https://account%d.blob.core.windows.net/container?sig=test", i),
			UploadMethod: ingestoptions.UploadMethodStorage,
		}
		containers = append(containers, container)
		for result := 0; result < 10; result++ {
			health.report(container, result < successes)
		}
	}
	list := NewContainerListWithHealth(containers, health)
	for range 4 {
		ranked := list.Ranked()
		for i, container := range ranked {
			if container != containers[len(containers)-1-i] {
				t.Fatalf("health tiers did not override rotation: index=%d target=%s", i, container.SasURL)
			}
		}
	}
	now = now.Add(healthBucketCount * healthBucketDuration)
	// With expired history, all destinations are healthy again and rotation resumes.
	if ranked := list.Ranked(); ranked[0] != containers[0] {
		t.Fatal("expired failures still deprioritized a destination")
	}
}

func TestDestinationHealthScope(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			failed := &ExtendedContainerInfo{SasURL: "https://same.example/workspace/first?sig=old", UploadMethod: method}
			sibling := &ExtendedContainerInfo{SasURL: "https://same.example/workspace/second?sig=other", UploadMethod: method}
			other := &ExtendedContainerInfo{SasURL: "https://other.example/workspace/folder", UploadMethod: method}
			list := NewRoundRobinContainerList([]*ExtendedContainerInfo{failed, sibling, other})
			list.ReportResult(failed, false)
			ranked := list.Ranked()
			if method == ingestoptions.UploadMethodStorage {
				if ranked[0] != other {
					t.Fatal("Blob account failure did not deprioritize all containers in that account")
				}
			} else if ranked[0] != sibling || ranked[2] != failed {
				t.Fatal("OneLake folder failure affected a sibling folder on the same host")
			}
			renewed := &ExtendedContainerInfo{SasURL: "https://same.example/workspace/first?sig=renewed", UploadMethod: method}
			refreshed := NewContainerListWithHealth([]*ExtendedContainerInfo{renewed, other}, list.health)
			if refreshed.Ranked()[0] != other {
				t.Fatal("SAS renewal cleared destination health")
			}
			oppositeMethod := ingestoptions.UploadMethodLake
			if method == oppositeMethod {
				oppositeMethod = ingestoptions.UploadMethodStorage
			}
			opposite := &ExtendedContainerInfo{SasURL: renewed.SasURL, UploadMethod: oppositeMethod}
			separate := NewContainerListWithHealth([]*ExtendedContainerInfo{opposite, other}, list.health)
			if separate.Ranked()[0] != opposite {
				t.Fatal("Blob and OneLake health were mixed")
			}
		})
	}
}

func TestRankedRetryOrderIsPrivate(t *testing.T) {
	a := &ExtendedContainerInfo{SasURL: "https://a.example/folder"}
	b := &ExtendedContainerInfo{SasURL: "https://b.example/folder"}
	list := NewRoundRobinContainerList([]*ExtendedContainerInfo{a, b})
	first, second := list.Ranked(), list.Ranked()
	if first[0] != a || first[1] != b || second[0] != b || second[1] != a {
		t.Fatal("uploads did not receive independent rotating retry orders")
	}
	second[0] = a
	if first[1] != b || list.Get(1) != b {
		t.Fatal("an upload changed another upload's retry order or the cached list")
	}
}

func TestDestinationHealthWeightsRecentResults(t *testing.T) {
	now := time.Unix(600, 0)
	health := NewDestinationHealth()
	health.now = func() time.Time { return now }
	container := &ExtendedContainerInfo{SasURL: "https://account.example/folder"}
	health.report(container, false)
	now = now.Add(5 * healthBucketDuration)
	health.report(container, true)
	stats := health.results[destinationHealthKey(container)]
	period := now.UnixNano() / int64(healthBucketDuration)
	if stats.tier(period) != 1 {
		t.Fatal("recent success was not weighted more heavily than the older failure")
	}
	now = now.Add(healthBucketDuration)
	if stats.tier(now.UnixNano()/int64(healthBucketDuration)) != 0 {
		t.Fatal("expired failure continued lowering the health tier")
	}
}

func TestDestinationHealthConcurrentUploads(t *testing.T) {
	list := NewRoundRobinContainerList([]*ExtendedContainerInfo{
		{SasURL: "https://a.example/first", UploadMethod: ingestoptions.UploadMethodLake},
		{SasURL: "https://a.example/second", UploadMethod: ingestoptions.UploadMethodLake},
	})
	var wg sync.WaitGroup
	for worker := range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 30 {
				order := list.Ranked()
				if len(order) != 2 || order[0] == order[1] {
					t.Error("concurrent selection lost a destination")
					return
				}
				list.ReportResult(order[0], worker%2 == 0)
			}
		}()
	}
	wg.Wait()
}
