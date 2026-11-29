package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestIdempotencyAndPaused(t *testing.T) {
	tmp := t.TempDir()
	db := filepath.Join(tmp, "tasks_history.json")
	tm := NewTaskManager(2, filepath.Join(tmp, "dl"), filepath.Join(tmp, "tmp"), "", "chrome", db)

	// 1) 幂等：同 key 两次，第二次复用
	id1, created1 := tm.CreateWithDirEx("https://x.com/a.m3u8", "a", nil, tm.downloadDir, 0, "", "key-A", false)
	id2, created2 := tm.CreateWithDirEx("https://x.com/a.m3u8", "a", nil, tm.downloadDir, 0, "", "key-A", false)
	if !created1 || created2 {
		t.Fatalf("idem: first created=%v, second created=%v (want true/false)", created1, created2)
	}
	if id1 != id2 {
		t.Fatalf("idem: ids differ %s vs %s", id1, id2)
	}
	if len(tm.order) != 1 {
		t.Fatalf("idem: want 1 task, got %d", len(tm.order))
	}

	// 2) 不同 key 新建
	_, created3 := tm.CreateWithDirEx("https://x.com/b.m3u8", "b", nil, tm.downloadDir, 0, "", "key-B", false)
	if !created3 || len(tm.order) != 2 {
		t.Fatalf("distinct key: created=%v tasks=%d", created3, len(tm.order))
	}

	// 3) paused：状态应为已暂停，无 cancel
	id4, created4 := tm.CreateWithDirEx("https://x.com/c.m3u8", "c", nil, tm.downloadDir, 0, "", "key-C", true)
	if !created4 {
		t.Fatalf("paused: not created")
	}
	tm.mu.RLock()
	st := tm.tasks[id4].Status
	cancel := tm.tasks[id4].cancel
	tm.mu.RUnlock()
	if st != StatusPaused {
		t.Fatalf("paused: status=%s want %s", st, StatusPaused)
	}
	if cancel != nil {
		t.Fatalf("paused: cancel should be nil (no goroutine started)")
	}

	// 4) 持久化后重建：幂等键与暂停状态都保留
	buf, err := os.ReadFile(db)
	if err != nil {
		t.Fatalf("read db: %v", err)
	}
	if len(buf) == 0 {
		t.Fatal("db empty")
	}
	tm2 := NewTaskManager(2, filepath.Join(tmp, "dl"), filepath.Join(tmp, "tmp"), "", "chrome", db)
	tm2.LoadTasks()
	if got := tm2.idemIndex["key-A"]; got != id1 {
		t.Fatalf("reload idem: got %s want %s", got, id1)
	}
	if got := tm2.idemIndex["key-C"]; got != id4 {
		t.Fatalf("reload idem paused: got %s want %s", got, id4)
	}
	tm2.mu.RLock()
	st2 := tm2.tasks[id4].Status
	tm2.mu.RUnlock()
	if st2 != StatusPaused {
		t.Fatalf("reload paused status=%s want %s", st2, StatusPaused)
	}

	// 5) 删除后 key 可复用
	tm2.Delete(id1)
	_, created5 := tm2.CreateWithDirEx("https://x.com/a.m3u8", "a", nil, tm2.downloadDir, 0, "", "key-A", false)
	if !created5 {
		t.Fatalf("after delete: should recreate with same key")
	}
}
