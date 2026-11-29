package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBrowseDir(t *testing.T) {
	tmp := t.TempDir()
	db := filepath.Join(tmp, "tasks_history.json")
	tm := NewTaskManager(2, filepath.Join(tmp, "dl"), filepath.Join(tmp, "tmp"), "", "chrome", db)

	// 目录结构：
	// downloads/
	//   ep01.mp4        （视频，根）
	//   ep01.m4a        （音频扩展名，也应列出）
	//   notes.txt       （非视频，不列）
	//   .hidden.mp4     （隐藏，不列）
	//   sub/ep02.ts     （视频，子目录）
	//   sub/readme.md   （非视频）
	mk := func(rel string) string {
		p := filepath.Join(tm.downloadDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0644); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, f := range []string{"ep01.mp4", "ep01.m4a", "notes.txt", ".hidden.mp4", "sub/ep02.ts", "sub/readme.md"} {
		mk(f)
	}

	// 1) 根目录：2 个文件 + 1 个子目录
	dirs, files, err := tm.BrowseDir("")
	if err != nil {
		t.Fatalf("root: %v", err)
	}
	if len(dirs) != 1 || dirs[0] != "sub" {
		t.Fatalf("root dirs: %v (want [sub])", dirs)
	}
	if len(files) != 2 {
		t.Fatalf("root files: %d (want 2) %v", len(files), files)
	}
	// 排序：ep01.m4a < ep01.mp4
	if files[0]["path"] != "ep01.m4a" || files[1]["path"] != "ep01.mp4" {
		t.Fatalf("root files order: %v %v", files[0]["path"], files[1]["path"])
	}

	// 2) 子目录
	_, files2, err := tm.BrowseDir("sub")
	if err != nil {
		t.Fatalf("sub: %v", err)
	}
	if len(files2) != 1 || files2[0]["path"] != "sub/ep02.ts" {
		t.Fatalf("sub files: %v", files2)
	}

	// 3) 防目录遍历：.. 与绝对路径都要拒绝
	if _, _, err := tm.BrowseDir("../../etc"); err == nil {
		t.Fatal("traversal: want error, got nil")
	}
	if _, _, err := tm.BrowseDir("/etc"); err == nil {
		t.Fatal("absolute: want error, got nil")
	}
	if _, _, err := tm.BrowseDir(`..\..\`); err == nil {
		t.Fatal("backslash traversal: want error, got nil")
	}

	// 4) 不存在的目录报错
	if _, _, err := tm.BrowseDir("no_such_dir"); err == nil {
		t.Fatal("missing dir: want error, got nil")
	}

	// 5) 子目录路径里夹带 .. 段应直接拒绝
	if _, _, err := tm.BrowseDir("sub/../sub"); err == nil {
		t.Fatal("dot-dot inside: want error, got nil")
	}
}
