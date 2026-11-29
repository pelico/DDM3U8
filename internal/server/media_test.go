package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// newMediaTestManager 构造一个最小 TaskManager 用于 MediaPath 测试
func newMediaTestManager(t *testing.T) (*TaskManager, string) {
	t.Helper()
	dir := t.TempDir()
	m := NewTaskManager(1, dir, dir, "", "", "")
	return m, dir
}

// touchFile 建一个带内容的文件
func touchFile(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("fake-media"), 0644); err != nil {
		t.Fatalf("写测试文件失败: %v", err)
	}
}

func TestMediaPathCompletedDownload(t *testing.T) {
	m, dir := newMediaTestManager(t)
	out := filepath.Join(dir, "video_0102_120000_abc.mp4")
	touchFile(t, out)
	id := "abcd1234"
	m.mu.Lock()
	m.tasks[id] = &Task{ID: id, Status: StatusDone, OutputFile: out, DownloadDir: dir}
	m.order = append(m.order, id)
	m.mu.Unlock()

	got, err := m.MediaPath(id)
	if err != nil {
		t.Fatalf("已完成任务应可播放: %v", err)
	}
	if got != out {
		t.Fatalf("路径不符: got=%s want=%s", got, out)
	}
}

func TestMediaPathAudioTask(t *testing.T) {
	m, dir := newMediaTestManager(t)
	out := filepath.Join(dir, "audio_xxx.m4a")
	touchFile(t, out)
	id := "abcd1235"
	m.mu.Lock()
	m.tasks[id] = &Task{
		ID: id, Status: "完成(音频)", DownloadDir: dir,
		AudioTarget: &AudioTarget{InputPath: filepath.Join(dir, "src.mp4"), OutputPath: out},
	}
	m.order = append(m.order, id)
	m.mu.Unlock()

	got, err := m.MediaPath(id)
	if err != nil {
		t.Fatalf("音频任务应可播放: %v", err)
	}
	if got != out {
		t.Fatalf("路径不符: got=%s want=%s", got, out)
	}
}

func TestMediaPathNotFinished(t *testing.T) {
	m, dir := newMediaTestManager(t)
	out := filepath.Join(dir, "video.mp4")
	touchFile(t, out)
	for _, status := range []string{StatusDownload, StatusQueued, StatusPaused, StatusFailed} {
		id := "abcd1236"
		m.mu.Lock()
		m.tasks[id] = &Task{ID: id, Status: status, OutputFile: out, DownloadDir: dir}
		m.mu.Unlock()
		if _, err := m.MediaPath(id); err == nil {
			t.Fatalf("状态 %q 不应可播放", status)
		}
		m.mu.Lock()
		delete(m.tasks, id)
		m.mu.Unlock()
	}
}

func TestMediaPathMissingFile(t *testing.T) {
	m, dir := newMediaTestManager(t)
	id := "abcd1237"
	m.mu.Lock()
	m.tasks[id] = &Task{ID: id, Status: StatusDone, OutputFile: filepath.Join(dir, "gone.mp4"), DownloadDir: dir}
	m.mu.Unlock()
	if _, err := m.MediaPath(id); err == nil {
		t.Fatal("文件不存在应报错")
	}
}

func TestMediaPathEscapeDownloadDir(t *testing.T) {
	m, dir := newMediaTestManager(t)
	// 目录结构: dir/downloads/ok.mp4 与 dir/outside.mp4
	dl := filepath.Join(dir, "downloads")
	_ = os.MkdirAll(dl, 0755)
	outside := filepath.Join(dir, "outside.mp4")
	touchFile(t, outside)
	id := "abcd1238"
	m.mu.Lock()
	m.tasks[id] = &Task{ID: id, Status: StatusDone, OutputFile: outside, DownloadDir: dl}
	m.mu.Unlock()
	if _, err := m.MediaPath(id); err == nil || !strings.Contains(err.Error(), "下载目录") {
		t.Fatalf("逃逸出下载目录的文件应被拒绝, got err=%v", err)
	}
}

func TestMediaPathTaskNotFound(t *testing.T) {
	m, _ := newMediaTestManager(t)
	if _, err := m.MediaPath("zzzz9999"); err == nil {
		t.Fatal("任务不存在应报错")
	}
}
