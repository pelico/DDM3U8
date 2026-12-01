package downloader

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pelico/DDM3U8-go/internal/m3u8"
)

// TestSavePlaylistCache 下载阶段应把媒体清单原文 + 源 URL 落盘到临时目录
//（在线播代理据此跳过首次播放的源站两趟往返）；master 清单与空目录不落盘。
func TestSavePlaylistCache(t *testing.T) {
	mediaBody := "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXT-X-MEDIA-SEQUENCE:0\n" +
		"#EXTINF:10.0,\nseg0.ts\n#EXTINF:10.0,\nseg1.ts\n#EXT-X-ENDLIST\n"
	srcURL := "http://cdn.example.com/vod/media.m3u8"

	// 1. 媒体清单 → 落盘两份文件
	dir := t.TempDir()
	pl, err := m3u8.Parse(bytes.NewReader([]byte(mediaBody)), srcURL)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if pl.IsMaster || len(pl.Segments) != 2 {
		t.Fatalf("解析结果不符: master=%v segments=%d", pl.IsMaster, len(pl.Segments))
	}
	SavePlaylistCache(dir, srcURL, pl, []byte(mediaBody), nil)

	raw, rerr := os.ReadFile(filepath.Join(dir, StreamPlaylistFile))
	if rerr != nil {
		t.Fatalf("清单缓存文件未生成: %v", rerr)
	}
	if !strings.Contains(string(raw), "#EXT-X-ENDLIST") {
		t.Error("缓存内容不是媒体清单原文")
	}
	src, serr := os.ReadFile(filepath.Join(dir, StreamPlaylistURLFile))
	if serr != nil {
		t.Fatalf("清单源URL文件未生成: %v", serr)
	}
	if strings.TrimSpace(string(src)) != srcURL {
		t.Errorf("源URL不符: got %q want %q", string(src), srcURL)
	}

	// 2. 缓存文件按保存的源 URL 重新解析（stream.go 快路径同款逻辑）
	//    → 分片 URI 应解析为绝对地址，缺的分片才能按 URL 找源站补拉
	pl2, perr := m3u8.Parse(bytes.NewReader(raw), strings.TrimSpace(string(src)))
	if perr != nil {
		t.Fatalf("缓存清单重新解析: %v", perr)
	}
	if len(pl2.Segments) != 2 || pl2.Segments[0].URI == "seg0.ts" {
		t.Errorf("重解析分片 URI 应为绝对地址: %+v", pl2.Segments[0].URI)
	}
	if pl2.IsLive {
		t.Error("带 ENDLIST 的 VOD 清单重解析不应判为 live")
	}

	// 3. master 清单不落盘
	dir2 := t.TempDir()
	master, err := m3u8.Parse(bytes.NewReader(
		[]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000\nmedia.m3u8\n")), "http://x/master.m3u8")
	if err != nil {
		t.Fatalf("parse master: %v", err)
	}
	SavePlaylistCache(dir2, "http://x/master.m3u8", master, []byte("#EXTM3U\n"), nil)
	if _, rerr := os.Stat(filepath.Join(dir2, StreamPlaylistFile)); !os.IsNotExist(rerr) {
		t.Error("master 清单不应落盘")
	}

	// 4. 空临时目录（未知下载目标）不落盘、不 panic
	SavePlaylistCache("", srcURL, pl, []byte(mediaBody), nil)
}
