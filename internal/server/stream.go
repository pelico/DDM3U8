package server

import (
	"context"
	"crypto/cipher"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/pelico/DDM3U8-go/internal/downloader"
	"github.com/pelico/DDM3U8-go/internal/m3u8"
)

// ============ 在线播放（边下边播）代理 ============
//
// 把任务源站的 m3u8 "本地化"后交给前端 hls.js 播放：
//   GET /api/stream/{taskId}/playlist.m3u8  重写后的播放列表（分片 URI 全部指向本代理）
//   GET /api/stream/{taskId}/seg/{n}        分片代理：先读 temp 缓存（seg_00000.ts，
//                                           与下载器断点续传同名同格式、同为解密后明文），
//                                           miss 才拉源站，解密后边播边落盘——
//                                           看过的分片 = 已下载的分片，正式下载直接复用
//   GET /api/stream/{taskId}/init           EXT-X-MAP 的 fMP4 init 段代理（落盘 _init.mp4）
//
// 关键行为：
//   - 分片已在 temp（下载器下过或在线播缓存过）→ 直接 serve，不碰源站
//   - 下载器正在下载同一分片（.part 占位）→ 等待它完成复用结果，避免重复请求源站
//   - byte-range 分片（一个物理文件切多段）→ 直接透传不落盘（缓存键复杂，主流程少见）
//   - AES-128：代理拉分片时解密（与下载器同一把 key 逻辑），重写后的 m3u8 删除
//     EXT-X-KEY 行——hls.js 拿到的已是明文分片，不需要也不应该再解密
//   - 已完成的任务不允许在线播（temp 已清理，成品走 /api/media 点播）

// segIndexRe 分片序号白名单：纯数字，杜绝路径注入
var segIndexRe = regexp.MustCompile(`^[0-9]{1,7}$`)

// streamTaskInfo 在线播代理所需的任务快照
type streamTaskInfo struct {
	URL         string
	UserAgent   string
	Referer     string
	Fingerprint string
	TempDir     string
	Timeout     time.Duration
}

// StreamTask 校验任务可在线播并返回代理所需信息。
// 允许状态：除"已完成"外的所有状态（失败/中断的任务 temp 里有部分分片，
// 正好实现"已下的直接播，缺的边下边播"）。
func (m *TaskManager) StreamTask(id string) (*streamTaskInfo, error) {
	m.mu.RLock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.RUnlock()
		return nil, fmt.Errorf("任务不存在")
	}
	status := t.Status
	info := &streamTaskInfo{
		URL:         t.URL,
		UserAgent:   t.cfg.UserAgent,
		Referer:     t.cfg.Referer,
		Fingerprint: t.cfg.Fingerprint,
		TempDir:     t.TempDir,
		Timeout:     t.cfg.Timeout,
	}
	m.mu.RUnlock()

	if info.URL == "" || !strings.HasPrefix(info.URL, "http") {
		return nil, fmt.Errorf("任务没有有效的 m3u8 地址")
	}
	if status == StatusDone {
		return nil, fmt.Errorf("任务已完成，请直接点播成品文件")
	}
	if info.TempDir == "" {
		return nil, fmt.Errorf("任务没有临时目录")
	}
	if info.Timeout <= 0 {
		info.Timeout = 60 * time.Second
	}
	return info, nil
}

// streamState 每任务的在线播状态：共享拉流客户端 + media playlist 缓存。
// 同一任务多个播放器会话/多次分片请求复用 uTLS client 与解密 key。
type streamState struct {
	client   *downloader.StreamClient
	playlist *m3u8.Playlist // 最近一次 media playlist（分片 URI/byte-range/加密信息）
}

// streamStateFor 取（或初始化）任务对应的 streamState。
// 条目极小（playlist 指针 + client），进程生命周期内保留，无需清理钩子。
func (s *Server) streamStateFor(id string, info *streamTaskInfo) (*streamState, error) {
	s.streamMu.Lock()
	defer s.streamMu.Unlock()
	if st, ok := s.streams[id]; ok {
		return st, nil
	}
	cfg := downloader.DefaultConfig()
	cfg.URL = info.URL
	cfg.UserAgent = info.UserAgent
	cfg.Referer = info.Referer
	cfg.Fingerprint = info.Fingerprint
	cfg.Timeout = info.Timeout
	cfg.TempDir = info.TempDir
	client := downloader.NewStreamClient(cfg, nil)
	if err := client.EnsureClient(); err != nil {
		return nil, fmt.Errorf("初始化拉流客户端: %w", err)
	}
	st := &streamState{client: client}
	s.streams[id] = st
	return st, nil
}

// loadPlaylist 拉取（或复用）media playlist。
// master → 选最高码率（与下载器行为一致）；live 流每次重新拉（清单在变化）。
func (s *Server) loadPlaylist(st *streamState, info *streamTaskInfo) (*m3u8.Playlist, error) {
	if st.playlist != nil && !st.playlist.IsLive {
		return st.playlist, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pl, err := st.client.FetchPlaylist(ctx, info.URL)
	if err != nil {
		return nil, err
	}
	for pl.IsMaster && len(pl.Variants) > 0 {
		best := pl.Variants[0]
		for _, v := range pl.Variants[1:] {
			if v.Bandwidth > best.Bandwidth {
				best = v
			}
		}
		pl, err = st.client.FetchPlaylist(ctx, best.URI)
		if err != nil {
			return nil, err
		}
	}
	if len(pl.Segments) == 0 {
		return nil, fmt.Errorf("播放列表中没有分片")
	}
	st.playlist = pl
	return pl, nil
}

// parseStreamPath 解析 /api/stream/{id}/{action} 路径
func parseStreamPath(p string) (id, action string, ok bool) {
	rest := strings.TrimPrefix(p, "/api/stream/")
	if rest == p || rest == "" {
		return "", "", false
	}
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	return parts[0], parts[1], true
}

// streamHandler GET /api/stream/{taskId}/{playlist.m3u8|seg/{n}|init}
// 同源相对路径：局域网 IP / Tailscale / Cloudflare Tunnel 均自动跟随页面 host。
func (s *Server) streamHandler(w http.ResponseWriter, r *http.Request) {
	id, action, ok := parseStreamPath(r.URL.Path)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "无效的流媒体路径"})
		return
	}
	// 任务 ID 白名单（uuid 前 8 位十六进制）
	if !taskIdRe.MatchString(id) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "无效的任务 ID"})
		return
	}
	info, err := s.tm.StreamTask(id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	st, err := s.streamStateFor(id, info)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}

	switch {
	case action == "playlist.m3u8" || action == "playlist":
		s.streamPlaylist(w, r, id, info, st)
	case strings.HasPrefix(action, "seg/"):
		s.streamSeg(w, r, id, info, st, strings.TrimPrefix(action, "seg/"))
	case action == "init":
		s.streamInit(w, r, id, info, st)
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "未知的流媒体动作"})
	}
}

// streamPlaylist 输出本地化重写的 m3u8。
// 重写规则：分片 URI → /api/stream/{id}/seg/{index}；EXT-X-KEY 行整行删除
//（分片已由代理解密）；EXT-X-MAP URI → /api/stream/{id}/init；其余 EXT 行保留。
func (s *Server) streamPlaylist(w http.ResponseWriter, r *http.Request, id string, info *streamTaskInfo, st *streamState) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "仅支持 GET"})
		return
	}
	pl, err := s.loadPlaylist(st, info)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取播放列表失败: " + err.Error()})
		return
	}

	var b strings.Builder
	b.WriteString("#EXTM3U\n")
	b.WriteString("#EXT-X-PLAYLIST-TYPE:VOD\n")
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", int(maxSegDuration(pl)+0.99))
	fmt.Fprintf(&b, "#EXT-X-MEDIA-SEQUENCE:%d\n", 0)
	if pl.MapURI != "" {
		fmt.Fprintf(&b, "#EXT-X-MAP:URI=\"%s/api/stream/%s/init\"\n", s.baseURL(r), id)
	}
	if pl.IsLive {
		b.WriteString("#EXT-X-PLAYLIST-TYPE:EVENT\n")
	}
	// 分片 URI 用数组下标（0..N-1，与下面 MEDIA-SEQUENCE:0 自洽），
	// 不能用 seg.Index——parser 会把 segIndex 初始化为 EXT-X-MEDIA-SEQUENCE 的值，
	// 很多 CDN 的 VOD 清单从 1 开始甚至更大，用它当 URI 序号会导致
	// hls.js 请求与 Segments 下标错位（第一分片丢失/整段播不出来）。
	for i, seg := range pl.Segments {
		fmt.Fprintf(&b, "#EXTINF:%.3f,\n", seg.Duration)
		fmt.Fprintf(&b, "/api/stream/%s/seg/%d\n", id, i)
	}
	if !pl.IsLive {
		b.WriteString("#EXT-X-ENDLIST\n")
	}

	w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
	w.Header().Set("Cache-Control", "no-store")
	w.Write([]byte(b.String()))
}

// maxSegDuration 返回最长分片时长（TARGETDURATION 用）
func maxSegDuration(pl *m3u8.Playlist) float64 {
	max := 0.0
	for _, seg := range pl.Segments {
		if seg.Duration > max {
			max = seg.Duration
		}
	}
	return max
}

// baseURL 返回 scheme://host（反代/隧道场景用 r.Host 即浏览器视角的 host）
func (s *Server) baseURL(r *http.Request) string {
	scheme := "http"
	if r.TLS != nil || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https") {
		scheme = "https"
	}
	return scheme + "://" + r.Host
}

// streamSeg 分片代理：缓存命中 serve 本地；miss 拉源站解密落盘后 serve。
func (s *Server) streamSeg(w http.ResponseWriter, r *http.Request, id string, info *streamTaskInfo, st *streamState, idxStr string) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "仅支持 GET"})
		return
	}
	if !segIndexRe.MatchString(idxStr) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "无效的分片序号"})
		return
	}
	idx, _ := strconv.Atoi(idxStr)
	pl, err := s.loadPlaylist(st, info)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取播放列表失败: " + err.Error()})
		return
	}
	if idx >= len(pl.Segments) {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "分片序号超出播放列表"})
		return
	}
	seg := pl.Segments[idx]

	// 磁盘缓存名与下载器一致用 seg.Index（parser 以 MEDIA-SEQUENCE 为起点编号），
	// 在线播看过的分片才能被正式下载的断点续传直接复用；
	// URL 序号（数组下标）与磁盘名解耦，仅在本函数内映射。
	segPath := filepath.Join(info.TempDir, fmt.Sprintf("seg_%05d.ts", seg.Index))
	// 1) 缓存命中（下载器下过 / 在线播缓存过）→ 直接 serve
	if fi, err := os.Stat(segPath); err == nil && fi.Size() > 0 {
		http.ServeFile(w, r, segPath)
		return
	}

	// 2) byte-range 分片：一个物理文件切多段，缓存键复杂，直接透传不解密不落盘
	if seg.ByteRange != nil {
		data, err := st.client.FetchSegment(r.Context(), seg.URI, seg.ByteRange, nil, nil, seg.Index)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取分片失败: " + err.Error()})
			return
		}
		w.Header().Set("Content-Type", "video/mp2t")
		w.Write(data)
		return
	}

	// 3) miss：拉源站（带任务 headers/指纹）→ 解密 → .part 占位落盘 → rename
	block, err := s.decryptBlockFor(st, pl, r.Context())
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "获取解密 key 失败: " + err.Error()})
		return
	}
	var fixedIV []byte
	if pl.Encryption != nil && pl.Encryption.IV != "" {
		if iv, err := downloader.ParseHexIV(pl.Encryption.IV); err == nil {
			fixedIV = iv
		}
	}
	data, err := st.client.FetchSegment(r.Context(), seg.URI, nil, block, fixedIV, seg.Index)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取分片失败: " + err.Error()})
		return
	}

	if err := writeSegFile(segPath, data); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "写缓存失败: " + err.Error()})
		return
	}
	http.ServeFile(w, r, segPath)
}

// decryptBlockFor 获取（并缓存）AES-128 解密 cipher；明文流返回 nil。
func (s *Server) decryptBlockFor(st *streamState, pl *m3u8.Playlist, ctx context.Context) (cipher.Block, error) {
	if pl.Encryption == nil || pl.Encryption.Method != "AES-128" || pl.Encryption.URI == "" {
		return nil, nil
	}
	return st.client.CipherFor(ctx, pl.Encryption.URI, pl.Encryption.Method)
}

// writeSegFile 原子写分片缓存：.part O_EXCL 占位 → 写入 → rename。
// 与下载器 downloadFile 同一套占位语义：.part 已存在说明下载器/另一播放会话
// 正在写同一分片，本请求轮询等待最终文件出现后复用（最多 30s）。
func writeSegFile(segPath string, data []byte) error {
	partPath := segPath + ".part"
	pf, err := os.OpenFile(partPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		// 占位失败：有人在写这个分片。轮询等它完成（rename 后 .part 消失）。
		deadline := time.Now().Add(30 * time.Second)
		for time.Now().Before(deadline) {
			time.Sleep(200 * time.Millisecond)
			if fi, err := os.Stat(segPath); err == nil && fi.Size() > 0 {
				return nil // 别人写完了，直接复用
			}
		}
		return fmt.Errorf("分片正被其它会话下载且超时未完成")
	}
	pf.Close()
	defer os.Remove(partPath)
	if err := os.WriteFile(partPath, data, 0644); err != nil {
		return err
	}
	return os.Rename(partPath, segPath)
}

// streamInit EXT-X-MAP init 段代理：拉源站（AES 情形下 init 段通常不加密，
// 与下载器 downloadFile(mapPath, ..., nil, 0) 行为一致不解密），缓存为 _init.mp4。
func (s *Server) streamInit(w http.ResponseWriter, r *http.Request, id string, info *streamTaskInfo, st *streamState) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "仅支持 GET"})
		return
	}
	pl, err := s.loadPlaylist(st, info)
	if err != nil || pl.MapURI == "" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "播放列表没有 init 段"})
		return
	}
	initPath := filepath.Join(info.TempDir, "_init.mp4")
	if fi, err := os.Stat(initPath); err == nil && fi.Size() > 0 {
		http.ServeFile(w, r, initPath)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	data, err := st.client.FetchRaw(ctx, pl.MapURI)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取 init 段失败: " + err.Error()})
		return
	}
	partPath := initPath + ".part"
	if _, err := os.OpenFile(partPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644); err == nil {
		_ = os.WriteFile(partPath, data, 0644)
		_ = os.Rename(partPath, initPath)
	}
	w.Header().Set("Content-Type", "video/mp4")
	w.Write(data)
}
