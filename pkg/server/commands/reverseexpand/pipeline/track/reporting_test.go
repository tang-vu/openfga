package track

import (
	"context"
	"testing"
)

func BenchmarkStatusPool(b *testing.B) {
	const concurrency = 1000

	var sp StatusPool

	reporters := make([]*Reporter, concurrency)

	for i := range concurrency {
		reporters[i] = sp.Register()
	}

	for b.Loop() {
		for i := range concurrency {
			go func() {
				reporters[i].Report()
			}()
		}
		sp.Wait(context.Background())
	}
}
