package gzip

import (
	"bytes"
	"fmt"
	"io"
	"math/rand"
	"testing"

	"time"
)

type countingWriter struct{ n int64 }

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

var benchLevels = []string{"Info", "Warning", "Error", "Verbose"}
var benchMessages = []string{
	"Request completed successfully",
	"Retrying operation after transient failure",
	"Cache miss for partition key",
	"Connection to storage account established",
	"Ingestion batch sealed and queued",
}

func csvPayload(size int, r *rand.Rand) []byte {
	var b bytes.Buffer
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, "%s,%s,host-%03d,%d,%d,%.3f,\"%s\"\n",
			start.Add(time.Duration(i)*time.Millisecond).Format(time.RFC3339Nano),
			benchLevels[r.Intn(len(benchLevels))], r.Intn(200), r.Intn(1_000_000),
			r.Intn(500), r.Float64()*1000, benchMessages[r.Intn(len(benchMessages))])
	}
	return b.Bytes()[:size]
}

func jsonPayload(size int, r *rand.Rand) []byte {
	var b bytes.Buffer
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; b.Len() < size; i++ {
		fmt.Fprintf(&b, `{"timestamp":"%s","level":"%s","host":"host-%03d","requestId":"%08x-%04x","durationMs":%d,"props":{"region":"westus%d","attempt":%d,"message":"%s"}}`+"\n",
			start.Add(time.Duration(i)*time.Millisecond).Format(time.RFC3339Nano),
			benchLevels[r.Intn(len(benchLevels))], r.Intn(200), r.Uint32(), r.Intn(1<<16),
			r.Intn(5000), r.Intn(3)+1, r.Intn(4), benchMessages[r.Intn(len(benchMessages))])
	}
	return b.Bytes()[:size]
}

func randomPayload(size int, r *rand.Rand) []byte {
	b := make([]byte, size)
	_, _ = r.Read(b)
	return b
}

// BenchmarkCompress compares the gzip providers on ingestion-like payloads through the SDK's Streamer.
// Compare providers with: benchstat -col /provider <results>
func BenchmarkCompress(b *testing.B) {
	payloads := []struct {
		name     string
		generate func(int, *rand.Rand) []byte
	}{
		{"csv", csvPayload},
		{"json", jsonPayload},
		{"random", randomPayload},
	}
	sizes := []struct {
		name string
		n    int
	}{
		{"1MB", 1 << 20},
		{"16MB", 16 << 20},
		{"100MB", 100 << 20},
	}
	providers := []struct {
		name         string
		gzipProvider Provider
	}{
		{"std", StandardLibrary},
		{"klauspost", Klauspost},
	}

	for _, p := range payloads {
		for _, s := range sizes {
			data := p.generate(s.n, rand.New(rand.NewSource(1)))
			for _, provider := range providers {
				b.Run(fmt.Sprintf("payload=%s/size=%s/provider=%s", p.name, s.name, provider.name), func(b *testing.B) {
					b.SetBytes(int64(len(data)))
					b.ReportAllocs()
					var out countingWriter
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						out.n = 0
						if _, err := io.Copy(&out, Compress(bytes.NewReader(data), provider.gzipProvider)); err != nil {
							b.Fatal(err)
						}
					}
					b.StopTimer()
					b.ReportMetric(float64(out.n)/float64(len(data)), "ratio")
				})
			}
		}
	}
}
