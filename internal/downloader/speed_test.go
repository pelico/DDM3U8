package downloader

import (
	"math"
	"testing"
	"time"
)

// 并发分片常在同一瞬间一齐完成：旧实现用「末样本-首样本」做分母，
// 分母趋近 0 时速度被放大成 GB/s 级假值。修复后分母下限 1s。
func TestSpeedBurstNoInflation(t *testing.T) {
	d := &Downloader{}
	// 两个 12MB 分片在 100ms 内接连完成
	d.speedWindow = []speedSample{
		{at: time.Now().Add(-100 * time.Millisecond), bytes: 12 << 20},
		{at: time.Now().Add(-50 * time.Millisecond), bytes: 12 << 20},
	}
	got := d.InstantSpeedBps()
	// 24MB / 至少 1s ≈ 24MB/s 上限；旧实现会算出 ~240MB/s
	if got > 25<<20 {
		t.Fatalf("burst speed inflated: got %.1f MB/s, want <= 25 MB/s", got/(1<<20))
	}
	if got <= 0 {
		t.Fatalf("speed should be positive, got %f", got)
	}
}

// 稳态：样本均匀铺满 30s 窗口，速度应等于窗口内平均速率
func TestSpeedSteadyState(t *testing.T) {
	d := &Downloader{}
	now := time.Now()
	total := int64(0)
	for i := 0; i < 30; i++ {
		b := int64(1 << 20) // 每秒 1 个 1MB 分片
		d.speedWindow = append(d.speedWindow, speedSample{at: now.Add(-time.Duration(29-i) * time.Second), bytes: b})
		total += b
	}
	got := d.InstantSpeedBps()
	want := float64(total) / 29 // now - 首样本 ≈ 29s
	if math.Abs(got-want)/want > 0.05 {
		t.Fatalf("steady speed mismatch: got %.0f B/s, want ~%.0f B/s", got, want)
	}
}

// 空窗口 / 单样本：速度为 0，不 panic
func TestSpeedEmptyWindow(t *testing.T) {
	d := &Downloader{}
	if got := d.InstantSpeedBps(); got != 0 {
		t.Fatalf("empty window speed should be 0, got %f", got)
	}
	d.speedWindow = []speedSample{{at: time.Now(), bytes: 100}}
	if got := d.InstantSpeedBps(); got != 0 {
		t.Fatalf("single sample speed should be 0, got %f", got)
	}
}

// recordSpeed 追加样本后口径一致
func TestRecordSpeedConsistent(t *testing.T) {
	d := &Downloader{}
	d.recordSpeed(4 << 20)
	time.Sleep(20 * time.Millisecond)
	got := d.recordSpeed(4 << 20)
	// 8MB 分母下限 1s → 8MB/s 左右，绝不可能是 800MB/s 级
	if got > 9<<20 {
		t.Fatalf("recordSpeed inflated: got %.1f MB/s, want <= 9 MB/s", got/(1<<20))
	}
}
