package server

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestParseStreamPath(t *testing.T) {
	if id, act, ok := parseStreamPath("/api/stream/abcd1234/playlist.m3u8"); !ok || id != "abcd1234" || act != "playlist.m3u8" {
		t.Fatalf("parseStreamPath playlist: %v %v %v", id, act, ok)
	}
	if id, act, ok := parseStreamPath("/api/stream/abcd1234/seg/12"); !ok || id != "abcd1234" || act != "seg/12" {
		t.Fatalf("parseStreamPath seg: %v %v %v", id, act, ok)
	}
	if _, _, ok := parseStreamPath("/api/stream/"); ok {
		t.Fatal("空路径应失败")
	}
	if _, _, ok := parseStreamPath("/api/stream/abcd1234"); ok {
		t.Fatal("缺 action 应失败")
	}
}

func TestStreamTaskValidation(t *testing.T) {
	m, dir := newMediaTestManager(t)
	add := func(id, status, url string) {
		m.mu.Lock()
		m.tasks[id] = &Task{ID: id, Status: status, URL: url, TempDir: filepath.Join(dir, id+"_temp"), DownloadDir: dir}
		m.mu.Unlock()
	}
	add("abcd1234", StatusDone, "http://x/a.m3u8")
	if _, err := m.StreamTask("abcd1234"); err == nil {
		t.Fatal("已完成任务不应允许在线播")
	}
	add("abcd1235", StatusDownload, "http://x/a.m3u8")
	info, err := m.StreamTask("abcd1235")
	if err != nil {
		t.Fatalf("下载中任务应允许在线播: %v", err)
	}
	if info.URL != "http://x/a.m3u8" {
		t.Fatalf("URL 不符: %s", info.URL)
	}
	add("abcd1236", StatusPaused, "")
	if _, err := m.StreamTask("abcd1236"); err == nil {
		t.Fatal("无 URL 任务应拒绝")
	}
	if _, err := m.StreamTask("zzzz9999"); err == nil {
		t.Fatal("任务不存在应拒绝")
	}
}

func TestWriteSegFileBasic(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "seg_00001.ts")
	if err := writeSegFile(segPath, []byte("hello-ts")); err != nil {
		t.Fatalf("writeSegFile: %v", err)
	}
	data, err := os.ReadFile(segPath)
	if err != nil || string(data) != "hello-ts" {
		t.Fatalf("内容不符: %v %q", err, data)
	}
	// .part 应被清理
	if _, err := os.Stat(segPath + ".part"); !os.IsNotExist(err) {
		t.Fatal(".part 应被清理")
	}
	// 已存在时直接复用不报错
	if err := writeSegFile(segPath, []byte("other")); err != nil {
		t.Fatalf("重复写入应通过（占位成功后 rename 覆盖）: %v", err)
	}
}

func TestWriteSegFileConflictThenReuse(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "seg_00002.ts")
	// 模拟下载器已占位，随后完成写入
	partPath := segPath + ".part"
	pfh, err := os.OpenFile(partPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatalf("占位失败: %v", err)
	}
	pfh.Close() // Windows 需及时关句柄，否则后续清理失败
	go func() {
		time.Sleep(600 * time.Millisecond)
		_ = os.WriteFile(segPath, []byte("from-downloader"), 0644)
		_ = os.Remove(partPath)
	}()
	done := make(chan error, 1)
	go func() { done <- writeSegFile(segPath, []byte("from-proxy")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("冲突后应复用下载器结果: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("writeSegFile 卡死")
	}
}
