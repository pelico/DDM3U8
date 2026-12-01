package server

import (
	"bytes"
	"context"
	"crypto/cipher"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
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
//   - 预取：serve 完 seg n 后后台预热 n+1..n+2 进 temp 缓存，前向快进/拖动
//     落点大概率已在磁盘上，seek 秒开；失败静默不影响正常拉取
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
	id       string // 任务 ID（日志定位用）
	client   *downloader.StreamClient
	playlist *m3u8.Playlist // 最近一次成功拉取的 media playlist

	// plFromCache：当前 playlist 是否来自下载阶段落盘的清单缓存。
	// 带 token 签名的源站 URL 会过期，分片拉取 403/410 时据此失效缓存、
	// 下一次清单请求改走源站拿新鲜 URL。
	plFromCache bool

	// playlist 拉取串行化（单飞）：并发请求排队等第一次拉取结果，避免
	// 播放预检 + hls.js + 分片请求同时打到源站各拉一份清单
	plMu        sync.Mutex
	plFetchedAt time.Time // 最近一次成功拉取时间（live 最小重拉间隔用）

	// 后台预取去重：正在预取的分片（数组下标）集合。
	prefetchMu      sync.Mutex
	prefetchRunning map[int]bool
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
	st := &streamState{id: id, client: client, prefetchRunning: make(map[int]bool)}
	s.streams[id] = st
	return st, nil
}

// loadPlaylist 拉取（或复用）media playlist。
// master → 选最高码率（与下载器行为一致）；live 流定期重拉（清单在变化）。
// 可靠性策略：
//   - 单飞：同一任务的清单拉取串行化，并发请求排队后直接读缓存结果
//   - 重试：失败重试最多 3 次（源站抖动时不至于直接给前端 502 黑屏）
//   - live 降级：重拉失败时回退上一份清单继续播（宁可旧一拍也不黑屏）
func (s *Server) loadPlaylist(st *streamState, info *streamTaskInfo) (*m3u8.Playlist, error) {
	st.plMu.Lock()
	defer st.plMu.Unlock()
	if st.playlist != nil && !st.playlist.IsLive {
		return st.playlist, nil
	}
	// live：清单短期内不会变，最小重拉间隔 3s，hls.js 轮询不至于次次打源站
	if st.playlist != nil && time.Since(st.plFetchedAt) < 3*time.Second {
		return st.playlist, nil
	}
	// 本地缓存快路径：下载开始时任务已在临时目录存过媒体清单（VOD 不变），
	// 直接复用，跳过"主清单→媒体清单"两趟源站串行往返——首次播放不再等源站。
	// 带签名 token 的清单 URL 可能过期：分片 403/410 时由 streamSeg 失效本缓存。
	if st.playlist == nil && info.TempDir != "" {
		if raw, rerr := os.ReadFile(filepath.Join(info.TempDir, downloader.StreamPlaylistFile)); rerr == nil {
			srcURL := info.URL
			if b, e2 := os.ReadFile(filepath.Join(info.TempDir, downloader.StreamPlaylistURLFile)); e2 == nil && len(bytes.TrimSpace(b)) > 0 {
				srcURL = strings.TrimSpace(string(b))
			}
			if pl, perr := m3u8.Parse(bytes.NewReader(raw), srcURL); perr == nil && !pl.IsLive && len(pl.Segments) > 0 {
				st.playlist = pl
				st.plFromCache = true
				st.plFetchedAt = time.Now()
				log.Printf("[stream %s] 清单命中本地缓存(下载阶段落盘): %d 分片, 0ms", st.id, len(pl.Segments))
				return pl, nil
			}
		}
	}
	var lastErr error
	t0 := time.Now()
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			// 退避重试：源站瞬时抖动（限流/断连）第二次基本都能过
			time.Sleep(time.Duration(attempt) * 700 * time.Millisecond)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		hops := 0
		fStart := time.Now()
		pl, err := st.client.FetchPlaylist(ctx, info.URL)
		hops++
		masterMs := -1 // 源 URL 是媒体清单（非 master）时保持 -1，日志里好区分
		if err == nil && pl.IsMaster {
			masterMs = int(time.Since(fStart).Milliseconds())
			for pl.IsMaster && len(pl.Variants) > 0 {
				best := pl.Variants[0]
				for _, v := range pl.Variants[1:] {
					if v.Bandwidth > best.Bandwidth {
						best = v
					}
				}
				mStart := time.Now()
				pl, err = st.client.FetchPlaylist(ctx, best.URI)
				hops++
				log.Printf("[stream %s] 媒体清单(选码率)耗时 %dms", st.id, time.Since(mStart).Milliseconds())
				if err != nil {
					break
				}
			}
		}
		cancel()
		if err == nil && len(pl.Segments) > 0 {
			log.Printf("[stream %s] 清单就绪: 请求 %d 次, 总耗时 %dms (主清单 %dms), 分片 %d, live=%v",
				st.id, hops, time.Since(t0).Milliseconds(), masterMs, len(pl.Segments), pl.IsLive)
			st.playlist = pl
			st.plFromCache = false // 来自源站的新鲜清单
			st.plFetchedAt = time.Now()
			return pl, nil
		}
		if err == nil {
			err = fmt.Errorf("播放列表中没有分片")
		}
		lastErr = err
		log.Printf("[stream %s] 清单拉取失败(尝试 %d/%d, 已耗时 %dms): %v",
			st.id, attempt+1, 3, time.Since(t0).Milliseconds(), err)
		// live 重拉失败：回退上一份清单，宁可内容旧一拍也不给前端 502
		if st.playlist != nil && st.playlist.IsLive {
			return st.playlist, nil
		}
	}
	return nil, lastErr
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
// （分片已由代理解密）；EXT-X-MAP URI → /api/stream/{id}/init；其余 EXT 行保留。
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
		s.prefetchAhead(pl, info, st, idx)
		return
	}

	// 2) miss：拉源站（带任务 headers/指纹）→ 解密 → 落盘
	//（byte-range 分片一个物理文件切多段，缓存键复杂，helper 内直接透传不落盘）
	data, err := s.fetchAndCacheSeg(st, pl, info, seg, segPath, r.Context())
	if err != nil {
		// 缓存清单里的 URL 可能带签名 token 已过期（403/410）：
		// 失效缓存清单，下一次清单请求改走源站拿新鲜 URL
		if st.plFromCache && (strings.Contains(err.Error(), "HTTP 403") || strings.Contains(err.Error(), "HTTP 410")) {
			st.plMu.Lock()
			st.playlist = nil
			st.plFromCache = false
			st.plMu.Unlock()
			log.Printf("[stream %s] 缓存清单分片 %d 拉取被拒(%v)，清单缓存已失效，将改走源站", st.id, idx, err)
		}
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "拉取分片失败: " + err.Error()})
		return
	}
	if seg.ByteRange != nil {
		w.Header().Set("Content-Type", "video/mp2t")
		w.Write(data)
	} else {
		http.ServeFile(w, r, segPath)
	}
	s.prefetchAhead(pl, info, st, idx)
}

// fetchAndCacheSeg 拉取单个分片（AES-128 时解密）并写磁盘缓存。
// byte-range 分片返回原始数据不落盘。并发安全（StreamClient 内部保证）。
func (s *Server) fetchAndCacheSeg(st *streamState, pl *m3u8.Playlist, info *streamTaskInfo, seg m3u8.Segment, segPath string, ctx context.Context) ([]byte, error) {
	block, err := s.decryptBlockFor(st, pl, ctx)
	if err != nil {
		return nil, fmt.Errorf("获取解密 key 失败: %w", err)
	}
	var fixedIV []byte
	if pl.Encryption != nil && pl.Encryption.IV != "" {
		if iv, err := downloader.ParseHexIV(pl.Encryption.IV); err == nil {
			fixedIV = iv
		}
	}
	data, err := st.client.FetchSegment(ctx, seg.URI, seg.ByteRange, block, fixedIV, seg.Index)
	if err != nil {
		return nil, err
	}
	if seg.ByteRange != nil {
		return data, nil
	}
	if err := writeSegFile(segPath, data); err != nil {
		return nil, fmt.Errorf("写缓存失败: %w", err)
	}
	return data, nil
}

// prefetchDepth serve 完一个分片后向后预取的分片数：
// 前向快进/拖动的落点大概率落在这 2 个分片里，命中磁盘缓存直接秒开。
const prefetchDepth = 2

// prefetchAhead 后台预取后续分片进 temp 缓存（serve 完 seg n 后预热 n+1..n+2）。
// 去重：已在预取中的分片跳过；已缓存的分片跳过；byte-range 分片无法落盘，预取链终止。
// 失败静默（预取只是预热，不影响的正常拉取）。
// pl 由调用方传入（避免无锁读 st.playlist 与 loadPlaylist 写入产生数据竞争）。
func (s *Server) prefetchAhead(pl *m3u8.Playlist, info *streamTaskInfo, st *streamState, servedIdx int) {
	if pl == nil {
		return
	}
	for d := 1; d <= prefetchDepth; d++ {
		next := servedIdx + d
		if next >= len(pl.Segments) {
			return
		}
		seg := pl.Segments[next]
		if seg.ByteRange != nil {
			return
		}
		segPath := filepath.Join(info.TempDir, fmt.Sprintf("seg_%05d.ts", seg.Index))
		if fi, err := os.Stat(segPath); err == nil && fi.Size() > 0 {
			continue
		}
		st.prefetchMu.Lock()
		if st.prefetchRunning[next] {
			st.prefetchMu.Unlock()
			continue
		}
		st.prefetchRunning[next] = true
		st.prefetchMu.Unlock()
		go func(seg m3u8.Segment, idx int, segPath string) {
			defer func() {
				st.prefetchMu.Lock()
				delete(st.prefetchRunning, idx)
				st.prefetchMu.Unlock()
			}()
			// 与请求解耦的后台超时：慢源站上预取也不占用播放请求的生死
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			_, _ = s.fetchAndCacheSeg(st, pl, info, seg, segPath, ctx)
		}(seg, next, segPath)
	}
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
