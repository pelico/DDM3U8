// Package server 提供 Web 服务，API 兼容原 Flask 版。
package server

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/pelico/DDM3U8-go/internal/downloader"
)

// 任务状态常量（与原 Flask 前端展示对齐）
const (
	StatusQueued     = "排队中"
	StatusDownload   = "下载中"
	StatusMerge      = "合并中"
	StatusConverting = "转换中" // 音频提取（ffmpeg 转 .m4a）
	StatusDone       = "已完成"
	StatusFailed     = "失败"
	StatusCanceled   = "已取消"
	StatusPaused     = "已暂停"
)

// Task 单个下载任务
type Task struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	URL        string    `json:"url"`
	Status     string    `json:"status"`
	Log        string    `json:"log"`
	Cmd        string    `json:"cmd,omitempty"`
	OutputFile string    `json:"output_file,omitempty"`
	CreatedAt  time.Time `json:"created_at"`

	// 幂等键：同 key 的任务只创建一次（来自 /down 的 idempotency_key）。
	// 持久化，重启后仍可去重。
	IdempotencyKey string `json:"idempotency_key,omitempty"`

	// 内部引用
	cfg       downloader.Config
	cancel    context.CancelFunc
	dl        *downloader.Downloader
	startedAt time.Time
	cmd       string

	// 手动恢复标记（不持久化）：定时暂停窗口内用户主动恢复的任务允许立即启动，
	// 窗口内新添加的排队任务则保持排队，窗口结束后由 evalSchedule 统一补跑。
	userResumed bool

	// 对外可见字段（与 armv7l 分支 Python 版对齐，中间件依赖这些字段同步任务）
	DownloadDir  string            `json:"download_dir,omitempty"`
	TempDir      string            `json:"temp_dir,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	FolderTarget string            `json:"folder_target,omitempty"`
	AudioTarget  *AudioTarget      `json:"audio_target,omitempty"`

	// CDN 预热结果（任务开始前对 m3u8 主机做 HEAD 测试）
	// PrewarmStatus: "unknown"(未测) / "ok"(200) / "warn"(>=400但<500) / "fail"(网络错误或5xx)
	// PrewarmMs: HEAD 请求耗时（毫秒，<=0 表示测速失败）
	PrewarmStatus string `json:"prewarm_status,omitempty"`
	PrewarmMs     int64  `json:"prewarm_ms,omitempty"`
	PrewarmHost   string `json:"prewarm_host,omitempty"`
}

// AudioTarget 音频提取任务的目标文件对（与 Python 版 audio_target 同形）
type AudioTarget struct {
	InputPath  string `json:"input_path"`
	OutputPath string `json:"output_path"`
}

// TaskManager 管理所有任务
type TaskManager struct {
	mu          sync.RWMutex
	tasks       map[string]*Task
	order       []string // 按创建时间倒序
	maxParallel int

	// idemIndex 幂等键 -> 任务ID，加速 /down 的重复检测。
	// 与 Task.IdempotencyKey 双写，删除任务时同步清理。
	idemIndex map[string]string

	// 全局限速（MB/s，0=不限速）。limitLimiter 是所有任务 downloader
	// 共享的全局限速器，limitMB 是持久化的用户设定值。
	limitMu      sync.Mutex
	limitMB      int
	limitLimiter *downloader.RateLimiter

	// 全局定时计划（见 schedule.go）：规则持久化，后台 goroutine 定时评估切换。
	// schedApplied 是上次应用的规则键；schedAutoPaused 记录被定时暂停的任务，
	// 窗口结束只恢复这批（手动恢复过的不受影响）。
	schedEnabled    bool
	schedRules      []ScheduleRule
	schedApplied    string
	schedAutoPaused map[string]bool
	schedMu         sync.Mutex

	downloadDir string
	tempBaseDir string
	ffmpegPath  string
	fingerprint string
	dbPath      string // 任务历史持久化路径（空则不持久化）

	// saveMu 串行化 saveTasks 调用：多个协程可能并发调 saveTasks
	//（如 runTask 完成 + 前端轮询触发 Snapshot + Delete 批量操作），
	// 不加锁会并发 json.Marshal + WriteFile 浪费 CPU 和 IO
	saveMu sync.Mutex

	// 列表缓存：ListFolders 每次 API 调用都全盘 ReadDir
	// 几十 GB 视频库时前端明显卡。加 5s TTL 自动过期（不手动 invalidate：
	// 新建/完成任务让前端能晚 5s 看到结果，代价小；避免增加 API 路径耦合）
	listCacheMu    sync.Mutex
	listCacheAt    time.Time
	listCacheFolds []string
}

// StatsSnapshot 暴露给前端的全局状态快照（/api/stats 用）
type StatsSnapshot struct {
	ActiveWorkers int     `json:"active_workers"` // 当前正在下载/合并/转换的任务数
	MaxWorkers    int     `json:"max_workers"`    // 并发上限
	QueuedTasks   int     `json:"queued_tasks"`   // 排队中的任务数
	CurrentSpeed  float64 `json:"current_speed"`  // 当前总下载速度 B/s
}

// Stats 返回全局状态快照（goroutine-safe）
func (m *TaskManager) Stats() StatsSnapshot {
	// 当前总速度 = 各活跃下载/转换任务瞬时速度之和。
	// downloader 各自维护 30s 滑动窗口（InstantSpeedBps），结果与单任务 UI 完全同口径，
	// 避免之前"窗口内字节/首尾样本时间差"的聚合在样本稀疏/密集时产生虚高。
	var active, queued int
	var currentSpeed float64
	m.mu.RLock()
	for _, id := range m.order {
		t := m.tasks[id]
		switch t.Status {
		case StatusDownload, StatusConverting:
			active++
			if t.dl != nil {
				currentSpeed += t.dl.InstantSpeedBps()
			}
		case StatusMerge:
			active++
		case StatusQueued:
			queued++
		}
	}
	m.mu.RUnlock()

	return StatsSnapshot{
		ActiveWorkers: active,
		MaxWorkers:    m.maxParallel,
		QueuedTasks:   queued,
		CurrentSpeed:  currentSpeed,
	}
}

// listCacheTTL 列表缓存有效期。短到能让"新文件"尽快可见，
// 长到能把高频轮询的 Walk 全部合并掉。
const listCacheTTL = 5 * time.Second

// NewTaskManager 创建任务管理器
func NewTaskManager(maxParallel int, downloadDir, tempBaseDir, ffmpegPath, fingerprint, dbPath string) *TaskManager {
	if maxParallel < 1 {
		maxParallel = 1
	}
	return &TaskManager{
		tasks:           map[string]*Task{},
		idemIndex:       map[string]string{},
		maxParallel:     maxParallel,
		limitLimiter:    downloader.NewRateLimiter(0), // 默认不限速
		schedAutoPaused: map[string]bool{},
		downloadDir:     downloadDir,
		tempBaseDir:     tempBaseDir,
		ffmpegPath:      ffmpegPath,
		fingerprint:     fingerprint,
		dbPath:          dbPath,
	}
}

// Create 创建新任务（使用默认下载目录）
func (m *TaskManager) Create(url, name string, headers map[string]string) string {
	return m.CreateWithDir(url, name, headers, m.downloadDir, 0, "")
}

// CreateWithDir 创建新任务（指定下载目录，用于 sub_path）
// concurrency/fingerprint 由前端传入，未传则用 manager 默认值（默认3并发、chrome指纹）
// 保留原签名兼容所有调用点；新能力（幂等/创建即暂停）走 CreateWithDirEx。
func (m *TaskManager) CreateWithDir(url, name string, headers map[string]string, downloadDir string, concurrency int, fingerprint string) string {
	id, _ := m.CreateWithDirEx(url, name, headers, downloadDir, concurrency, fingerprint, "", false)
	return id
}

// CreateWithDirEx 是 CreateWithDir 的完整版。
//   - idemKey 非空时：若已有同 key 任务则直接复用，返回 (已有ID, false)，不新建；
//   - URL 活跃去重：同 URL 已有活跃任务（排队/下载/合并/转换/暂停）时直接
//     复用，返回 (已有ID, false)，不新建——对齐 Python 版"链接已存在活跃任务
//     则跳过"的行为。网页前端不传 idempotency_key，靠这条挡住重复添加。
//     失败/中断/完成/取消不算活跃，重新添加可正常新建（重试语义）。
//   - paused=true 时：任务以"已暂停"入队且不触发调度，用户从网页点"恢复"才开始下载。
//
// 返回 (任务ID, 是否新建)。
func (m *TaskManager) CreateWithDirEx(url, name string, headers map[string]string, downloadDir string, concurrency int, fingerprint, idemKey string, paused bool) (string, bool) {
	// 幂等 + URL 活跃去重：持写锁统一检查，命中则不新建
	m.mu.Lock()
	if idemKey != "" {
		if existingID, ok := m.idemIndex[idemKey]; ok {
			if _, still := m.tasks[existingID]; still {
				m.mu.Unlock()
				return existingID, false
			}
			// 索引指向已删除的任务，清掉陈旧条目
			delete(m.idemIndex, idemKey)
		}
	}
	for _, oid := range m.order {
		ot := m.tasks[oid]
		if ot == nil || ot.URL != url {
			continue
		}
		switch ot.Status {
		case StatusQueued, StatusDownload, StatusMerge, StatusConverting, StatusPaused, "等待FFmpeg", "已中断":
			m.mu.Unlock()
			return oid, false
		}
	}
	m.mu.Unlock()

	id := uuid.New().String()[:8]
	ts := time.Now().Format("0102_150405")
	fullName := fmt.Sprintf("%s_%s_%s", name, ts, id[:3])

	cfg := downloader.DefaultConfig()
	cfg.URL = url
	cfg.FFmpegPath = m.ffmpegPath
	cfg.Fingerprint = m.fingerprint
	if fingerprint != "" {
		cfg.Fingerprint = fingerprint // 前端传入的指纹覆盖全局
	}
	if concurrency > 0 {
		cfg.Concurrency = concurrency // 前端传入的并发覆盖默认
	}
	cfg.Headers = headers
	cfg.Output = filepath.Join(downloadDir, fullName+".mp4")
	cfg.TempDir = filepath.Join(downloadDir, fullName+"_temp")
	if ua := headers["User-Agent"]; ua != "" {
		cfg.UserAgent = ua
	}
	if ref := headers["Referer"]; ref != "" {
		cfg.Referer = ref
	}

	status, initLog := StatusQueued, "等待执行..."
	if paused {
		status, initLog = StatusPaused, "已暂停（创建即暂停），点恢复开始下载"
	}
	task := &Task{
		ID:        id,
		Name:      fullName,
		URL:       url,
		Status:    status,
		Log:       initLog,
		CreatedAt: time.Now(),
		cfg:       cfg,
		// 对外可见字段：中间件通过 download_dir / temp_dir / headers 同步任务进度
		DownloadDir:    downloadDir,
		TempDir:        cfg.TempDir,
		Headers:        headers,
		IdempotencyKey: idemKey,
	}
	task.cmd = buildCmdString(cfg)

	m.mu.Lock()
	// 二次检查：从上面的幂等检查到这里之间，可能有并发请求刚建了同 key 任务。
	// 持锁再查一次，确保同 key 只会有一个任务。
	if idemKey != "" {
		if existingID, ok := m.idemIndex[idemKey]; ok {
			if _, still := m.tasks[existingID]; still {
				m.mu.Unlock()
				return existingID, false
			}
		}
	}
	m.tasks[id] = task
	m.order = append([]string{id}, m.order...)
	if idemKey != "" {
		m.idemIndex[idemKey] = id
	}
	m.mu.Unlock()

	// 异步做 CDN 预热（HEAD 测试 m3u8 主机响应时间和状态码）：
	//   - 给前端一个"CDN 状态"图标显示，避免"先看到失败才知道 CDN 不通"
	//   - 用独立 goroutine + 短超时（3s），不影响任务正常入队
	// 测试失败一律不阻塞任务创建（失败只是不显示图标）
	host := extractHost(url)
	if host != "" {
		go m.prewarmCDN(task, host)
	}

	m.saveTasks() // 持久化：新建任务即落盘
	// paused=true 时不触发调度：任务静止在"已暂停"，等用户从网页点"恢复"。
	// 这样从源头消除"建完立即暂停"与 schedule/runTask 抢占状态的竞态。
	if !paused {
		go m.schedule()
	}

	return id, true
}

// extractHost 从 URL 抽取主机部分（scheme://host/path → host）
// 出错返回空字符串（调用方据此跳过预热）
func extractHost(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Host == "" {
		return ""
	}
	return u.Host
}

// prewarmCDN 对 host 做一次 HEAD 测试，记录响应时间和状态码到 task 字段
// 真实场景 CDN 通常会拒绝 HEAD（403/405），但 TCP 连接 + TLS 握手时间能反映链路质量。
// timeout 设为 3s，宁可预热失败也不阻塞任务创建。
func (m *TaskManager) prewarmCDN(t *Task, host string) {
	if t == nil || host == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	probe := &http.Client{
		Timeout: 3 * time.Second,
		// 不跟随重定向：CDN 预热只测链路，不去关心业务跳转
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	probeURL := "https://" + host + "/"
	req, err := http.NewRequestWithContext(ctx, "HEAD", probeURL, nil)
	if err != nil {
		m.updatePrewarm(t, "fail", 0, host)
		return
	}
	// 同样的 User-Agent 与指纹不能保证（downloader 用 uTLS），但通用 UA 即可触发 CDN
	// bot 检测也能大致反映真实下载路径的"能不能连上 + 多久握手"
	req.Header.Set("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/133.0.0.0 Safari/537.36")

	start := time.Now()
	resp, err := probe.Do(req)
	elapsed := time.Since(start).Milliseconds()
	if err != nil {
		// 网络层失败（DNS / TCP / TLS / 超时）
		m.updatePrewarm(t, "fail", elapsed, host)
		return
	}
	_ = resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 400:
		m.updatePrewarm(t, "ok", elapsed, host)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		// 4xx 通常是 HEAD 被拒（405/403），但链路通了 → 标 warn
		m.updatePrewarm(t, "warn", elapsed, host)
	default:
		// 5xx 服务端异常
		m.updatePrewarm(t, "fail", elapsed, host)
	}
}

// updatePrewarm 原子地把预热结果写回 task（m.mu 加锁，保证前端轮询看到一致值）
func (m *TaskManager) updatePrewarm(t *Task, status string, ms int64, host string) {
	m.mu.Lock()
	t.PrewarmStatus = status
	t.PrewarmMs = ms
	t.PrewarmHost = host
	m.mu.Unlock()
}

// buildCmdString 生成展示用的命令字符串
func buildCmdString(cfg downloader.Config) string {
	parts := []string{"ddm3u8-go"}
	parts = append(parts, "-url", cfg.URL)
	parts = append(parts, "-save-dir", filepath.Dir(cfg.Output))
	parts = append(parts, "-save-name", strings.TrimSuffix(filepath.Base(cfg.Output), ".mp4"))
	parts = append(parts, "-concurrency", fmt.Sprintf("%d", cfg.Concurrency))
	parts = append(parts, "-fingerprint", cfg.Fingerprint)
	if cfg.Referer != "" {
		parts = append(parts, "-referer", cfg.Referer)
	}
	if cfg.UserAgent != "" {
		parts = append(parts, "-user-agent", cfg.UserAgent)
	}
	return strings.Join(parts, " ")
}

// schedule 调度任务执行（保证 maxParallel 并发上限）
// 下载/合并/音频转换任务共用并发槽：音频任务（AudioTarget!=nil）也由这里统一调度，
// 避免"一次性创建大量音频任务时全部同时起 ffmpeg 进程"不受 maxParallel 约束。
func (m *TaskManager) schedule() {
	// 单轮循环把可启动的排队任务尽量填满到 maxParallel，每轮重新统计 active，
	// 任务启动用 goroutine 不阻塞本函数。窗口内新添加的任务保持排队，
	// 窗口结束后由 evalSchedule 触发补跑。
	// 定时暂停窗口生效时，只放行"用户手动恢复"的排队任务（userResumed）；
	// 先在锁外判定，暂停窗口未生效（绝大多数情况）时行为与原来完全一致。
	pausedWindow := m.schedPauseActive()
	m.mu.Lock()
	for {
		active := 0
		for _, id := range m.order {
			t := m.tasks[id]
			if t.Status == StatusDownload || t.Status == StatusMerge || t.Status == StatusConverting {
				active++
			}
		}
		if active >= m.maxParallel {
			break
		}
		var pick *Task
		for _, id := range m.order {
			t := m.tasks[id]
			if t.Status == StatusQueued && (!pausedWindow || t.userResumed) {
				pick = t
				break
			}
		}
		if pick == nil {
			break
		}
		pick.userResumed = false // 启动即清除标记
		// 占位（check-then-act 竞态防护：先标记非 Queued，避免并发 schedule 重复选中同任务）
		if pick.AudioTarget != nil {
			pick.Status = StatusConverting // 音频占位
		} else {
			pick.Status = StatusDownload // 占位，runTask 内会重新设置完整运行时字段
		}
		m.mu.Unlock()
		if pick.AudioTarget != nil {
			go m.runAudioExtract(pick)
		} else {
			go m.runTask(pick)
		}
		m.mu.Lock()
	}
	m.mu.Unlock()
}

// runTask 在 goroutine 中执行单个任务
func (m *TaskManager) runTask(t *Task) {
	// 任务结束（成功/失败/暂停）说明释放了一个并发槽，触发 schedule 补位排队任务
	defer func() { go m.schedule() }()
	ctx, cancel := context.WithCancel(context.Background())
	// 进度日志节流时间戳（原子读写，避免每个分片都抢 m.mu）
	// 用 atomic.Int64 而不是裸 int64：32-bit ARM 上 int64 栈变量不能保证 8 字节对齐，
	// 裸 atomic.LoadInt64/CompareAndSwapInt64 会触发同样的 unaligned 64-bit atomic panic。
	var lastProgressNanos atomic.Int64

	m.mu.Lock()
	// 竞态防护：schedule 占位(StatusDownload)到本函数加锁之间，若用户已暂停/取消，
	// 不再覆盖状态、不启动下载，直接让出并发槽。
	if t.Status == StatusPaused || t.Status == StatusCanceled {
		m.mu.Unlock()
		cancel()
		return
	}
	t.cancel = cancel
	t.Status = StatusDownload
	t.startedAt = time.Now()
	// 启动时记录"下载命令"风格的日志（对齐 yt-dlp 版本的可观测性）
	t.Log = fmt.Sprintf("[调度器] 任务开始: URL=%s 输出=%s 指纹=%s 并发=%d 临时目录=%s",
		t.cfg.URL, t.cfg.Output, t.cfg.Fingerprint, t.cfg.Concurrency, t.cfg.TempDir)
	t.dl = downloader.New(t.cfg, func(format string, v ...interface{}) {
		msg := fmt.Sprintf(format, v...)
		// "progress done/total/failed" 是高频进度日志，原子节流避免每个分片都抢 m.mu：
		// 1000 分片 × 10 并发原本要 3000 次锁（m.mu + progressMu.RLock），
		// 节流后只在 500ms 间隔才抢一次 m.mu，CPU 大幅下降。
		if strings.HasPrefix(msg, "progress ") {
			now := time.Now().UnixNano()
			last := lastProgressNanos.Load()
			if now-last < int64(500*time.Millisecond) {
				return // 节流命中，不抢任何锁
			}
			// CAS 抢刷新权，避免多个 goroutine 同时写 t.Log
			if !lastProgressNanos.CompareAndSwap(last, now) {
				return
			}
			var done, total, failed int
			var bytes int64
			var speed float64
			_, _ = fmt.Sscanf(msg, "progress %d/%d/%d/%d/%f", &done, &total, &failed, &bytes, &speed)
			m.mu.Lock()
			defer m.mu.Unlock()
			if total > 0 {
				logLine := fmt.Sprintf("下载中: %d/%d (%.0f%%)",
					done, total, float64(done)/float64(total)*100)
				// 基于已下载字节估算最终文件大小
				if done > 0 && bytes > 0 {
					avg := bytes / int64(done)
					estTotal := avg * int64(total)
					logLine += fmt.Sprintf(" | %s/%s",
						downloader.FormatBytes(bytes), downloader.FormatBytes(estTotal))
				}
				// 显示当前下载速度
				if speed > 0 {
					logLine += fmt.Sprintf(" | %s/s", downloader.FormatBytes(int64(speed)))
				}
				t.Log = logLine
			} else {
				t.Log = fmt.Sprintf("下载中: 已完成 %d", done)
			}
			return
		}
		// 其他日志（拉取 m3u8、合并、错误、seg 失败等低频）直接覆盖
		m.mu.Lock()
		defer m.mu.Unlock()
		t.Log = msg
	})
	// 注入全局限速器：所有任务共享同实例，限制总下载带宽（nil 字段即不限速）
	t.dl.SetLimiter(m.limitLimiter)
	// 注入握手失败回调：到阈值(5次)自动暂停，避免无限触发 CDN bot 风控
	t.dl.OnHandshakeFails = func() {
		m.Pause(t.ID)
	}
	// 主动掐检测：不再自动暂停（一个慢分片拖死整集太重），
	// 只在 downloader 内部把 abuseFails 置位，让后续分片 timeout 翻倍到 120s，
	// 给 CDN 一个"等流量过去"的窗口。任务继续跑，最终成功最好，
	// 真不行也会 retry 耗尽后正常失败，前端可手动暂停。
	t.dl.OnAbuseDetected = nil
	// 合并阶段开始回调：把 task.Status 切到"合并中"，前端立刻从"下载中 100%"
	// 切到"合并中"展示，避免老镜像"卡 100% 不变"的体验问题。
	t.dl.OnMergeStart = func() {
		m.mu.Lock()
		if t.Status == StatusDownload {
			t.Status = StatusMerge
		}
		m.mu.Unlock()
	}
	m.mu.Unlock()

	// 执行下载
	result, err := t.dl.Run(ctx)
	m.mu.Lock()
	// 先保存 dl 引用（lastNote 需要读 progress），再清空运行时字段
	dl := t.dl
	t.cancel = nil
	t.dl = nil

	if err != nil {
		// 若是 Pause 主动取消 ctx（status 已被设为 已暂停），保留已暂停状态，
		// 不覆盖为失败——这样前端能正确显示"已暂停"和"恢复+强合"按钮
		if t.Status == StatusPaused {
			m.mu.Unlock()
			m.logSegDurationSummary(t, dl) // 输出耗时分布，方便判断"主动掐 vs 慢网"
			m.saveTasks()                  // 持久化
			return
		}
		t.Status = StatusFailed
		t.Log = fmt.Sprintf("❌ %v  末尾输出: %s", err, lastNote(dl))
		m.mu.Unlock()
		m.logSegDurationSummary(t, dl) // 失败时也输出耗时分布
		// 失败时保留 temp_dir，方便点"强合"复用已下载分片
		m.saveTasks() // 持久化：状态变更
		return
	}
	t.Status = StatusDone
	t.OutputFile = result.OutputFile
	if result.Failed > 0 {
		// best-effort 完成：缺失分片已被黑场占位填充
		t.Log = fmt.Sprintf("✅ 完成(部分失败): %s", result.OutputFile)
	} else {
		t.Log = fmt.Sprintf("✅ 完成: %s", result.OutputFile)
	}
	tempDir := t.cfg.TempDir
	m.mu.Unlock()
	m.logSegDurationSummary(t, dl) // 成功时也输出耗时分布
	// 下载+合并均成功后清理 temp_dir（对齐 armv7l）
	if tempDir != "" {
		_ = os.RemoveAll(tempDir)
	}
	m.saveTasks() // 持久化：完成
}

// logSegDurationSummary 输出下载摘要到指定 task 的 t.Log
// 成功：总数/总耗时/平均速度
// 失败：总数/快速失败(<30s)占比/主要错误类型分布
// 帮助区分"主动掐流量"（<30s 快速失败集中）和"自然慢网"（耗时走满 60s）
// 注意：本函数内部自行加锁 m.mu，调用方必须未持有 m.mu，否则死锁
func (m *TaskManager) logSegDurationSummary(t *Task, dl *downloader.Downloader) {
	if t == nil || dl == nil {
		return
	}
	success, failed := dl.SegDurations()
	if len(success) == 0 && len(failed) == 0 {
		return
	}

	var lines []string

	// ---- 成功分片统计 ----
	if len(success) > 0 {
		var totalElapsed time.Duration
		var totalBytes int64
		var realCount int // elapsed > 0 的"实际下载"分片数（断点续传缓存的 elapsed=0 不计入平均）
		var realBytes int64
		for _, s := range success {
			totalBytes += s.Bytes
			if s.Elapsed > 0 {
				totalElapsed += s.Elapsed
				realBytes += s.Bytes
				realCount++
			}
		}
		avgElapsed := time.Duration(0)
		if realCount > 0 {
			avgElapsed = totalElapsed / time.Duration(realCount)
		}
		var avgSpeed float64
		if totalElapsed > 0 {
			avgSpeed = float64(realBytes) / totalElapsed.Seconds()
		}

		// 区分"实际下载"和"缓存命中"两个数字，便于断点续传场景诊断
		cachedCount := len(success) - realCount
		lines = append(lines, fmt.Sprintf(
			"[摘要] 成功 %d 个 (下载 %d + 缓存 %d) (总耗时 %s, 平均 %s/片, 平均速度 %s/s)",
			len(success),
			realCount, cachedCount,
			totalElapsed.Truncate(time.Second),
			avgElapsed.Truncate(time.Second),
			downloader.FormatBytes(int64(avgSpeed)),
		))
	}

	// ---- 失败分片统计 ----
	if len(failed) > 0 {
		fastFails := 0
		errCount := map[string]int{}
		for _, f := range failed {
			if f.Elapsed < 30*time.Second {
				fastFails++
			}
			// 错误信息归一化：去掉具体数字（如 seg 编号、port、字节数）便于聚合
			errCount[normalizeErr(f.Err)]++
		}
		// 取 Top 3 错误类型
		type kv struct {
			err string
			n   int
		}
		var top []kv
		for e, n := range errCount {
			top = append(top, kv{e, n})
		}
		sort.Slice(top, func(i, j int) bool { return top[i].n > top[j].n })
		if len(top) > 3 {
			top = top[:3]
		}
		var topStrs []string
		for _, k := range top {
			topStrs = append(topStrs, fmt.Sprintf("%s(%d)", k.err, k.n))
		}

		// 主动掐判定：快速失败占比 > 70% 且至少 3 个失败样本
		// 给出一行明确建议，让用户/前端日志区一眼看出是被掐了还是慢网
		hint := ""
		pct := fastFails * 100 / len(failed)
		if len(failed) >= 3 && pct >= 70 {
			hint = " ⚠️ 高度疑似主动掐流量"
		} else if pct >= 50 {
			hint = " (部分疑似主动掐)"
		}

		lines = append(lines, fmt.Sprintf(
			"[失败分片] %d 个 (快速失败<30s: %d 个, %d%%)%s | 主要错误: %s",
			len(failed), fastFails, pct, hint, strings.Join(topStrs, ", "),
		))
	}

	if len(lines) == 0 {
		return
	}

	// 追加到 t.Log（多行用 \n 拼接，前端日志区按行展示）
	m.mu.Lock()
	extra := strings.Join(lines, "\n")
	if t.Log != "" && !strings.HasSuffix(t.Log, "\n") {
		t.Log += "\n"
	}
	t.Log += extra
	m.mu.Unlock()
}

// normalizeErr 归一化错误信息，去掉易变部分（seg 编号、port、地址等）
// 让相似的错误能聚合到一起，而不是被具体数字打散
func normalizeErr(s string) string {
	if s == "" {
		return ""
	}
	// 截断到第一个 ":" 前（通常是 "context deadline exceeded" 这种）
	if i := strings.Index(s, ":"); i > 0 && i < 60 {
		return strings.TrimSpace(s[:i])
	}
	// 截断到第一个 "(" 或 "[" 前
	for _, sep := range []string{"(", "["} {
		if i := strings.Index(s, sep); i > 0 && i < 80 {
			return strings.TrimSpace(s[:i])
		}
	}
	if len(s) > 60 {
		return s[:60] + "..."
	}
	return s
}

// lastNote 返回下载器最近一条进度备注
func lastNote(d *downloader.Downloader) string {
	if d == nil {
		return ""
	}
	p := d.Progress()
	if p.Note != "" {
		return p.Note
	}
	return fmt.Sprintf("status=%s, total=%d, done=%d, failed=%d", p.Status, p.Total, p.Done, p.Failed)
}

// removeTempDir 删除任务的临时分片目录（幂等，目录不存在不报错）
// 对齐 armv7l：取消/删除/清理/完成/强合成功时都要清理缓存
func removeTempDir(t *Task) {
	if t == nil || t.cfg.TempDir == "" {
		return
	}
	_ = os.RemoveAll(t.cfg.TempDir)
}

// Pause 暂停任务：取消正在执行的下载 context，但保留 temp_dir 与已下载分片，
// 之后可点"恢复"断点续传。状态置为"已暂停"，对齐 armv7l 的 pause 语义。
func (m *TaskManager) Pause(id string) bool {
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return false
	}
	// 仅活跃任务可暂停（含音频提取 StatusConverting：杀掉 ffmpeg）
	if t.Status != StatusDownload && t.Status != StatusQueued && t.Status != StatusMerge && t.Status != StatusConverting {
		m.mu.Unlock()
		return false
	}
	if t.cancel != nil {
		t.cancel()
	}
	t.Status = StatusPaused
	if t.AudioTarget != nil {
		// 音频转换无断点：ffmpeg 被终止，恢复时从头重新转换
		t.Log = "已暂停（音频转换恢复将重新开始）"
	} else {
		t.Log = "已暂停，保留缓存可恢复"
	}
	m.mu.Unlock()
	// 注意：必须在锁外调用 saveTasks，否则 saveTasks 内部 RLock 会与
	// 当前 goroutine 持有的 Lock 死锁（Go RWMutex 不允许同 goroutine 既 Lock 又 RLock）
	m.saveTasks() // 持久化
	return true
}

// Cancel 取消任务（仅下载中/排队中/合并中/转换中），并清理 temp_dir
func (m *TaskManager) Cancel(id string) bool {
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return false
	}
	// 转换中（音频提取）也允许取消：杀掉 ffmpeg 进程
	if t.Status != StatusDownload && t.Status != StatusQueued && t.Status != StatusMerge && t.Status != StatusConverting {
		m.mu.Unlock()
		return false
	}
	if t.cancel != nil {
		t.cancel()
	}
	t.Status = StatusCanceled
	t.Log = "任务已取消"
	tempDir := t.cfg.TempDir
	m.mu.Unlock()
	// 在锁外做磁盘 IO
	if tempDir != "" {
		_ = os.RemoveAll(tempDir)
	}
	m.saveTasks() // 持久化
	return true
}

// Resume 恢复任务：重新入队（用于失败/取消/暂停后重启）
// 对齐 armv7l：已暂停也允许恢复，且 downloader 会跳过已存在的分片实现断点续传
func (m *TaskManager) Resume(id string) bool {
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return false
	}
	if t.Status != StatusFailed && t.Status != StatusCanceled && t.Status != StatusPaused && t.Status != StatusDone {
		m.mu.Unlock()
		return false
	}
	t.Status = StatusQueued
	t.Log = "等待执行（恢复）..."
	t.OutputFile = ""
	// 手动恢复标记：定时暂停窗口内用户主动恢复的任务允许立即启动（用户覆盖优先）。
	// retryFailedForSchedule 走的也是这里，但其只在 full/limit 窗口触发，无冲突。
	t.userResumed = true
	m.mu.Unlock()

	m.saveTasks() // 持久化
	// audio_target 任务（音频转换）同样入队走统一调度，受 maxParallel 约束
	go m.schedule()
	return true
}

// Merge 强制合并：复用已下载的分片重新合并
// 适用于下载完成但合并失败的场景
func (m *TaskManager) Merge(id string) bool {
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return false
	}
	// 已完成 / 失败 / 已暂停 都允许强合（暂停时复用已下载的分片）
	if t.Status != StatusDone && t.Status != StatusFailed && t.Status != StatusPaused {
		m.mu.Unlock()
		return false
	}
	t.Status = StatusMerge
	t.Log = "强制合并中..."
	m.mu.Unlock()

	m.saveTasks() // 持久化
	go m.runMerge(t)
	return true
}

// runMerge 在 goroutine 中执行强制合并
func (m *TaskManager) runMerge(t *Task) {
	// 复用原 cfg 重新跑合并步骤
	// Downloader 的 Run 会重新下载分片，不适合强合
	// 这里直接调 ffmpeg concat 重新合并已有分片
	ctx, cancel := context.WithCancel(context.Background())
	m.mu.Lock()
	t.cancel = cancel
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		t.cancel = nil
		m.mu.Unlock()
	}()

	// 直接用 downloader 的 merge 重新合并
	// 构造一个最小 Downloader 只为调 merge
	d := downloader.New(t.cfg, func(format string, v ...interface{}) {
		m.mu.Lock()
		t.Log = fmt.Sprintf(format, v...)
		m.mu.Unlock()
	})
	// 直接调 merge 需要重新解析 playlist（拿 segments 列表和 MapURI）
	// 简化处理：直接调用 ffmpeg concat 已有 .ts 文件
	err := d.MergeOnly(ctx, t.cfg.TempDir, t.cfg.Output)
	m.mu.Lock()
	if err != nil {
		t.Status = StatusFailed
		t.Log = fmt.Sprintf("❌ 强合失败: %v", err)
		m.mu.Unlock()
		// 强合失败保留 temp_dir，便于再次尝试
		m.saveTasks() // 持久化
		return
	}
	t.Status = StatusDone
	t.OutputFile = t.cfg.Output
	t.Log = fmt.Sprintf("✅ 强合完成: %s", t.cfg.Output)
	tempDir := t.cfg.TempDir
	m.mu.Unlock()
	// 强合成功后清理 temp_dir（对齐 armv7l）
	if tempDir != "" {
		_ = os.RemoveAll(tempDir)
	}
	m.saveTasks() // 持久化
}

// CreateLocalMerge 创建一个"本地缓存合并"任务（不重新下载，直接复用 tempDir 中已有的 .ts 分片）
// folderPath 是已存在分片的临时目录绝对路径，folderName 用于输出文件名与展示
// 命名规则：去掉 tempDir 名的 _temp 后缀，加 _merge，如 video_xxx_temp → video_xxx_merge.mp4
func (m *TaskManager) CreateLocalMerge(folderPath, folderName string) string {
	id := uuid.New().String()[:8]
	// 简化命名：去掉 _temp 后缀加 _merge，避免过长
	// 原 local_video_xxx_temp_yyy_zzz.mp4 → video_xxx_merge.mp4
	base := strings.TrimSuffix(folderName, "_temp")
	if base == folderName {
		// 没有 _temp 后缀，原样用
		base = folderName
	}
	fullName := base + "_merge"

	cfg := downloader.DefaultConfig()
	cfg.URL = "local://" + folderName // 占位，不参与下载
	cfg.FFmpegPath = m.ffmpegPath
	cfg.Fingerprint = m.fingerprint
	cfg.TempDir = folderPath
	cfg.Output = filepath.Join(m.downloadDir, fullName+".mp4")
	cfg.NoMerge = false // 走 MergeOnly

	task := &Task{
		ID:        id,
		Name:      fullName,
		URL:       cfg.URL,
		Status:    StatusMerge,
		Log:       "强制合并中（本地缓存）...",
		CreatedAt: time.Now(),
		cfg:       cfg,
		// 对外可见字段：与 armv7l Python 版对齐（folder_target 标识本地合并源目录）
		DownloadDir:  m.downloadDir,
		TempDir:      folderPath,
		FolderTarget: folderName,
	}
	task.cmd = fmt.Sprintf("ddm3u8-go --merge-only --temp-dir %s --output %s", folderPath, cfg.Output)

	m.mu.Lock()
	m.tasks[id] = task
	m.order = append([]string{id}, m.order...)
	m.mu.Unlock()

	m.saveTasks() // 持久化
	// 直接进入合并流程（不走 schedule/runTask，避免重新下载）
	go m.runMerge(task)
	return id
}

// CreateAudioExtract 创建一个"音频提取"任务：调用 ffmpeg 把视频文件转成 .m4a 音频。
// inputPath / outputPath 是绝对路径；ffmpegPath 用于指定 ffmpeg 二进制。
// 任务会进入 schedule 自动运行（与下载任务共用并发槽）。
func (m *TaskManager) CreateAudioExtract(inputPath, outputPath, ffmpegPath string) string {
	id := uuid.New().String()[:8]
	// 任务名直接取输出文件的基名（去扩展名），保证任务列表跟实际产物对得上，
	// 避免之前"源名_时间戳_id"与 .m4a 文件名不一致造成误认。
	baseName := filepath.Base(outputPath)
	nameOnly := strings.TrimSuffix(baseName, filepath.Ext(baseName))
	taskName := nameOnly

	task := &Task{
		ID:        id,
		Name:      taskName,
		URL:       "音频提取: " + baseName,
		Status:    StatusQueued,
		Log:       "等待转换...",
		CreatedAt: time.Now(),
		cfg: downloader.Config{
			FFmpegPath: ffmpegPath,
		},
		// 对外可见字段：与 armv7l Python 版 audio_target 同形
		DownloadDir: filepath.Dir(inputPath),
		AudioTarget: &AudioTarget{
			InputPath:  inputPath,
			OutputPath: outputPath,
		},
	}
	task.cmd = fmt.Sprintf("ffmpeg -y -i %s -vn -acodec aac -b:a 96k %s", inputPath, outputPath)

	m.mu.Lock()
	m.tasks[id] = task
	m.order = append([]string{id}, m.order...)
	m.mu.Unlock()

	m.saveTasks() // 持久化
	// 入队走统一调度器，避免大量音频任务同时起 ffmpeg 不受 maxParallel 限制
	go m.schedule()
	return id
}

// runAudioExtract 跑 ffmpeg 提取音频；同时解析 -progress 输出，
// 把「百分比 / 已用时间 / 总时长 / 速度 / 输出大小」写入 t.Log，前端
// 进度条会通过 t.Log 中的 "X%" 自动渲染。
//
// 设计要点：
//   - ffmpeg 加 -progress pipe:1 -nostats：stdout 输出干净的 key=value 行
//     （out_time, speed, total_size, progress=continue|end），stderr 仅用于
//     解析初始 "Duration: HH:MM:SS.xx" 拿总时长
//   - 进度更新限流到 500ms 一次：前端轮询 2s/次，没必要每 50ms 都写锁；
//     也避免 t.Log 抖动干扰视觉
func (m *TaskManager) runAudioExtract(t *Task) {
	// 转换结束（成功/失败）说明释放了并发槽，触发 schedule 补位排队任务
	defer func() { go m.schedule() }()
	if t.AudioTarget == nil {
		return
	}
	inputPath := t.AudioTarget.InputPath
	outputPath := t.AudioTarget.OutputPath
	ffmpegPath := t.cfg.FFmpegPath
	if ffmpegPath == "" {
		ffmpegPath = "ffmpeg"
	}

	// 转"转换中" + 注册 cancel
	m.mu.Lock()
	// 竞态防护：与 runTask 同理，schedule 占位后若已被暂停/取消则直接让出槽
	if t.Status == StatusPaused || t.Status == StatusCanceled {
		m.mu.Unlock()
		return
	}
	t.Status = StatusConverting
	if t.cancel != nil {
		t.cancel()
	}
	t.cancel = nil
	ctx, cancel := context.WithCancel(context.Background())
	t.cancel = cancel
	m.mu.Unlock()
	defer cancel()

	t.Log = "开始提取音频（解析时长）..."
	m.saveTasks()

	cmd := exec.CommandContext(ctx, ffmpegPath,
		"-y", "-nostats", "-progress", "pipe:1",
		"-i", inputPath,
		"-vn", "-acodec", "aac", "-b:a", "96k",
		outputPath,
	)
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		m.mu.Lock()
		t.Status = StatusFailed
		t.Log = fmt.Sprintf("❌ ffmpeg 启动失败: %v", err)
		m.mu.Unlock()
		m.saveTasks()
		return
	}

	// 总时长（秒，浮点）；stderr 解析后写入，多 goroutine 只写一次
	var totalDurSec atomic.Pointer[float64]
	durRe := regexp.MustCompile(`Duration:\s+(\d+):(\d+):(\d+(?:\.\d+)?)`)

	// stderr：解析 Duration（ffmpeg 启动早期会往 stderr 打这一行）
	go func() {
		scanner := bufio.NewScanner(stderr)
		// 进度信息不带 "Duration:" 时长=0 字节，行长通常 < 1KB，64KB 缓冲足够
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			if dm := durRe.FindStringSubmatch(line); dm != nil && totalDurSec.Load() == nil {
				h, _ := strconv.ParseFloat(dm[1], 64)
				min, _ := strconv.ParseFloat(dm[2], 64)
				sec, _ := strconv.ParseFloat(dm[3], 64)
				d := h*3600 + min*60 + sec
				totalDurSec.Store(&d)
				// 拿到总时长后立刻刷一次 log，让前端立刻有百分比而不是 0%
				m.mu.Lock()
				t.Log = fmt.Sprintf("[音频提取] 0.0%% | 00:00:00 / %s | 速度 N/A | 输出 0 B",
					formatHmsFloat(*totalDurSec.Load()))
				m.mu.Unlock()
			}
		}
	}()

	// stdout：解析 key=value 进度
	go func() {
		scanner := bufio.NewScanner(stdout)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		var outSec float64
		var totalSize int64
		var speedX float64
		var lastLog time.Time
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			key, val, ok := strings.Cut(line, "=")
			if !ok {
				continue
			}
			switch key {
			case "out_time":
				// "HH:MM:SS.uuuuuu"
				if v, err := parseHms(val); err == nil {
					outSec = v
				}
			case "total_size":
				if v, err := strconv.ParseInt(val, 10, 64); err == nil {
					totalSize = v
				}
			case "speed":
				// "1.5x" 或 "N/A"
				if strings.HasSuffix(val, "x") {
					if f, err := strconv.ParseFloat(strings.TrimSuffix(val, "x"), 64); err == nil {
						speedX = f
					}
				}
			case "progress":
				// 限流：500ms 内只更新一次
				if val != "continue" || time.Since(lastLog) < 500*time.Millisecond {
					continue
				}
				lastLog = time.Now()
				var pct float64
				var totalPtr = totalDurSec.Load()
				if totalPtr != nil && *totalPtr > 0 {
					pct = outSec / *totalPtr * 100
					if pct > 100 {
						pct = 100
					}
				}
				logLine := fmt.Sprintf("[音频提取] %.1f%% | %s / %s | 速度 %s | 输出 %s",
					pct,
					formatHmsFloat(outSec),
					formatHmsPtr(totalDurSec.Load()),
					formatSpeedX(speedX),
					downloader.FormatBytes(totalSize),
				)
				m.mu.Lock()
				t.Log = logLine
				m.mu.Unlock()
			}
		}
	}()

	err := cmd.Wait()
	m.mu.Lock()
	if err != nil {
		// ffmpeg 被 pause/cancel 主动终止（ctx 取消）：Pause/Cancel 已把状态改成
		// "已暂停"/"已取消"，这里不能覆盖成"失败"。
		if ctx.Err() == nil {
			t.Status = StatusFailed
			t.Log = fmt.Sprintf("❌ FFmpeg转换失败(退出码:%d)", cmd.ProcessState.ExitCode())
		}
	} else {
		t.Status = "完成(音频)"
		t.Log = "✅ 音频提取成功: " + filepath.Base(outputPath)
	}
	t.cancel = nil
	m.mu.Unlock()
	m.saveTasks()
}

// parseHms 解析 ffmpeg "HH:MM:SS.uuuuuu" / "Duration: HH:MM:SS.xx" 格式，返回秒
func parseHms(s string) (float64, error) {
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 {
		return 0, fmt.Errorf("invalid time: %q", s)
	}
	h, err := strconv.ParseFloat(parts[0], 64)
	if err != nil {
		return 0, err
	}
	min, err := strconv.ParseFloat(parts[1], 64)
	if err != nil {
		return 0, err
	}
	sec, err := strconv.ParseFloat(parts[2], 64)
	if err != nil {
		return 0, err
	}
	return h*3600 + min*60 + sec, nil
}

// formatHmsFloat 把秒数格式化为 HH:MM:SS（用于已用时间）
func formatHmsFloat(sec float64) string {
	if sec < 0 {
		sec = 0
	}
	total := int64(sec)
	h := total / 3600
	m := (total % 3600) / 60
	s := total % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

// formatHmsPtr 把 *float64 秒数格式化为 HH:MM:SS，nil 时返回 "--:--:--"
func formatHmsPtr(sec *float64) string {
	if sec == nil {
		return "--:--:--"
	}
	return formatHmsFloat(*sec)
}

// formatSpeedX 格式化 ffmpeg speed 值（1.5 → "1.5x"，0 → "N/A"）
func formatSpeedX(s float64) string {
	if s <= 0 {
		return "N/A"
	}
	return fmt.Sprintf("%.1fx", s)
}

// Delete 删除任务记录（不能删除活跃中的）；同时清理 temp_dir
func (m *TaskManager) Delete(id string) bool {
	m.mu.Lock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.Unlock()
		return false
	}
	if t.Status == StatusDownload || t.Status == StatusQueued || t.Status == StatusMerge {
		m.mu.Unlock()
		return false
	}
	tempDir := t.cfg.TempDir
	delete(m.tasks, id)
	// 同步清理幂等索引，删除后同 key 可再次创建
	if t.IdempotencyKey != "" && m.idemIndex[t.IdempotencyKey] == id {
		delete(m.idemIndex, t.IdempotencyKey)
	}
	for i, x := range m.order {
		if x == id {
			m.order = append(m.order[:i], m.order[i+1:]...)
			break
		}
	}
	m.mu.Unlock()
	// 在锁外做磁盘 IO：删除残留缓存
	if tempDir != "" {
		_ = os.RemoveAll(tempDir)
	}
	m.saveTasks() // 持久化
	return true
}

// DeleteFile 删除已完成任务的成品文件并清理任务记录（前端删除按钮，二次确认后调用）。
// 与"清理记录"（Clear/ClearSelected，只清记录不动成品文件）语义相反：
// 这里是文件 + 记录一起删。返回删除的文件大小（字节）。
func (m *TaskManager) DeleteFile(id string) (int64, error) {
	// MediaPath 内含完成态校验 + 文件存在校验 + downloadDir 之下防逃逸校验
	path, err := m.MediaPath(id)
	if err != nil {
		return 0, err
	}
	var size int64
	if fi, err := os.Stat(path); err == nil {
		size = fi.Size()
	}
	if err := os.Remove(path); err != nil {
		return 0, fmt.Errorf("删除文件失败: %w", err)
	}
	// 文件删掉后把任务记录也清掉（含幂等索引与 temp 残留）
	if !m.Delete(id) {
		return size, fmt.Errorf("文件已删除但清理任务记录失败")
	}
	return size, nil
}

// Clear 清除所有非活跃任务；同时清理各自的 temp_dir
func (m *TaskManager) Clear() int {
	m.mu.Lock()
	var tempDirs []string
	n := 0
	for id, t := range m.tasks {
		if t.Status == StatusDownload || t.Status == StatusQueued || t.Status == StatusMerge {
			continue
		}
		if t.cfg.TempDir != "" {
			tempDirs = append(tempDirs, t.cfg.TempDir)
		}
		delete(m.tasks, id)
		if t.IdempotencyKey != "" && m.idemIndex[t.IdempotencyKey] == id {
			delete(m.idemIndex, t.IdempotencyKey)
		}
		n++
	}
	// 重建 order
	newOrder := []string{}
	for _, id := range m.order {
		if _, ok := m.tasks[id]; ok {
			newOrder = append(newOrder, id)
		}
	}
	m.order = newOrder
	m.mu.Unlock()
	// 在锁外做磁盘 IO
	for _, d := range tempDirs {
		_ = os.RemoveAll(d)
	}
	m.saveTasks() // 持久化
	return n
}

// Snapshot 返回所有任务的快照（按 order 排序）+ 活跃 worker 数
type Snapshot struct {
	Tasks         map[string]TaskView `json:"tasks"`
	TaskOrder     []string            `json:"task_order"`
	ActiveWorkers int                 `json:"active_workers"`
	MaxWorkers    int                 `json:"max_workers"`
	// 以下字段与 StatsSnapshot 同义：并入 tasks 响应，前端一次轮询同时
	// 喂任务列表和底部状态坞，省掉一半请求（/api/stats 仍保留供外部调用）
	QueuedTasks  int     `json:"queued_tasks"`
	CurrentSpeed float64 `json:"current_speed"`
}

// TaskView 是对外暴露的任务视图（去掉内部字段）
//
// 字段命名与 armv7l 分支 Python 版严格对齐：download_dir / temp_dir / headers /
// folder_target / audio_target / cmd_str。这样外部中间件可以无缝对接 go-core 后端。
type TaskView struct {
	ID           string            `json:"id"`
	Name         string            `json:"name"`
	URL          string            `json:"url"`
	Status       string            `json:"status"`
	Log          string            `json:"log"`
	Cmd          string            `json:"cmd,omitempty"`
	CmdStr       string            `json:"cmd_str,omitempty"` // 与 Python 版兼容（Python 区分 cmd list 与 cmd_str 字符串）
	OutputFile   string            `json:"output_file,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	DownloadDir  string            `json:"download_dir,omitempty"`
	TempDir      string            `json:"temp_dir,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	FolderTarget string            `json:"folder_target,omitempty"`
	AudioTarget  *AudioTarget      `json:"audio_target,omitempty"`
	Progress     ProgressView      `json:"progress"`

	// CDN 预热（任务开始时对 m3u8 主机做 HEAD 测速）
	PrewarmStatus string `json:"prewarm_status,omitempty"`
	PrewarmMs     int64  `json:"prewarm_ms,omitempty"`
	PrewarmHost   string `json:"prewarm_host,omitempty"`
}

// ProgressView 进度视图（映射 downloader.Progress）
type ProgressView struct {
	Total   int    `json:"total"`
	Done    int    `json:"done"`
	Failed  int    `json:"failed"`
	Current int    `json:"current"`
	Status  string `json:"status"`
}

// Snapshot 返回当前快照
func (m *TaskManager) Snapshot() Snapshot {
	m.mu.RLock()
	defer m.mu.RUnlock()
	active := 0
	queued := 0
	var currentSpeed float64
	tasksView := map[string]TaskView{}
	for _, id := range m.order {
		t := m.tasks[id]
		if t.Status == StatusDownload || t.Status == StatusMerge {
			active++
		}
		if t.Status == StatusQueued {
			queued++
		}
		if (t.Status == StatusDownload || t.Status == StatusConverting) && t.dl != nil {
			// 与 Stats() 同口径：活跃下载/转换任务瞬时速度求和
			currentSpeed += t.dl.InstantSpeedBps()
		}
		v := TaskView{
			ID:            t.ID,
			Name:          t.Name,
			URL:           t.URL,
			Status:        t.Status,
			Log:           t.Log,
			Cmd:           t.cmd,
			CmdStr:        t.cmd, // 与 armv7l Python 版同名同义
			OutputFile:    t.OutputFile,
			CreatedAt:     t.CreatedAt,
			DownloadDir:   t.DownloadDir,
			TempDir:       t.TempDir,
			Headers:       t.Headers,
			FolderTarget:  t.FolderTarget,
			AudioTarget:   t.AudioTarget,
			PrewarmStatus: t.PrewarmStatus,
			PrewarmMs:     t.PrewarmMs,
			PrewarmHost:   t.PrewarmHost,
		}
		if t.dl != nil {
			p := t.dl.Progress()
			v.Progress = ProgressView{
				Total: p.Total, Done: p.Done, Failed: p.Failed,
				Current: p.Current, Status: p.Status,
			}
		}
		tasksView[id] = v
	}
	return Snapshot{
		Tasks: tasksView, TaskOrder: append([]string(nil), m.order...),
		ActiveWorkers: active, MaxWorkers: m.maxParallel,
		QueuedTasks: queued, CurrentSpeed: currentSpeed,
	}
}

// Get 返回单个任务（含详细调试信息）
func (m *TaskManager) Get(id string) (TaskView, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.tasks[id]
	if !ok {
		return TaskView{}, false
	}
	v := TaskView{
		ID: t.ID, Name: t.Name, URL: t.URL, Status: t.Status,
		Log: t.Log, Cmd: t.cmd, CmdStr: t.cmd,
		OutputFile: t.OutputFile, CreatedAt: t.CreatedAt,
		DownloadDir: t.DownloadDir, TempDir: t.TempDir,
		Headers: t.Headers, FolderTarget: t.FolderTarget,
		AudioTarget:   t.AudioTarget,
		PrewarmStatus: t.PrewarmStatus,
		PrewarmMs:     t.PrewarmMs,
		PrewarmHost:   t.PrewarmHost,
	}
	if t.dl != nil {
		p := t.dl.Progress()
		v.Progress = ProgressView{
			Total: p.Total, Done: p.Done, Failed: p.Failed,
			Current: p.Current, Status: p.Status,
		}
	}
	return v, true
}

// MaskCookieInHeaders 复制 headers 并把 Cookie 值脱敏为前 20 字符 + "..."，
// 与 armv7l 分支 Python 版 /api/task/{id}/debug 行为一致。
// 用于暴露给前端的调试接口，避免 Cookie 完整泄露。
func MaskCookieInHeaders(h map[string]string) map[string]string {
	if h == nil {
		return nil
	}
	out := make(map[string]string, len(h))
	for k, v := range h {
		if strings.EqualFold(k, "Cookie") && len(v) > 20 {
			out[k] = v[:20] + "...(已脱敏)"
		} else {
			out[k] = v
		}
	}
	return out
}

// videoExts 音频提取支持的视频/音频扩展名
var videoExts = map[string]bool{".mp4": true, ".ts": true, ".mkv": true, ".m4a": true, ".avi": true}

// BrowseDir 浏览下载目录下的子目录与视频文件（音频提取手动选择用）。
// rel 为相对 downloadDir 的路径，"" 表示下载目录根；内部做防目录遍历校验。
// 不走 TTL 缓存：浏览需要实时反映当前目录内容。
func (m *TaskManager) BrowseDir(rel string) ([]string, []map[string]interface{}, error) {
	rel = strings.TrimSpace(strings.ReplaceAll(rel, "\\", "/"))
	rel = strings.Trim(rel, "/")
	// 严格校验：路径里不允许出现 .. 段（防目录遍历，直接拒绝而非静默过滤）
	for _, seg := range strings.Split(rel, "/") {
		if seg == ".." {
			return nil, nil, fmt.Errorf("路径不允许包含 ..")
		}
	}
	// 逐段过滤（空段 / . 段）
	parts := strings.Split(rel, "/")
	clean := make([]string, 0, len(parts))
	for _, seg := range parts {
		seg = strings.TrimSpace(seg)
		if seg == "" || seg == "." {
			continue
		}
		clean = append(clean, seg)
	}
	root := m.downloadDir
	if len(clean) > 0 {
		root = filepath.Join(m.downloadDir, filepath.Join(clean...))
	}
	// 双保险：最终路径必须在 downloadDir 内
	if r, err := filepath.Rel(m.downloadDir, root); err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return nil, nil, fmt.Errorf("路径超出下载目录范围")
	}

	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, nil, fmt.Errorf("无法读取目录: %w", err)
	}
	dirs := []string{}
	files := []map[string]interface{}{}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, ".") {
			continue
		}
		if e.IsDir() {
			dirs = append(dirs, name)
			continue
		}
		ext := strings.ToLower(filepath.Ext(name))
		if !videoExts[ext] {
			continue
		}
		relPath := strings.Join(append(clean, name), "/")
		size := int64(0)
		if info, err := e.Info(); err == nil {
			size = info.Size()
		}
		files = append(files, map[string]interface{}{
			"name": name,
			"path": relPath,
			"size": size,
		})
	}
	sort.Strings(dirs)
	sort.Slice(files, func(i, j int) bool {
		return files[i]["name"].(string) < files[j]["name"].(string)
	})
	return dirs, files, nil
}

// MediaPath 返回已完成任务成品文件的绝对路径（点播播放用）。
// 只允许三种完成态：已完成 / 完成(强合) / 完成(音频)。
// 路径来源：音频任务取 AudioTarget.OutputPath，下载任务取 OutputFile（兜底 cfg.Output）。
// 校验：文件存在且必须位于任务 downloadDir 之下（双保险防路径逃逸）。
// 不暴露任意文件读取：调用方只能按任务 ID 播放该任务自己的成品。
func (m *TaskManager) MediaPath(id string) (string, error) {
	m.mu.RLock()
	t, ok := m.tasks[id]
	if !ok {
		m.mu.RUnlock()
		return "", fmt.Errorf("任务不存在")
	}
	status := t.Status
	var p string
	switch {
	case t.AudioTarget != nil:
		p = t.AudioTarget.OutputPath
	case t.OutputFile != "":
		p = t.OutputFile
	default:
		p = t.cfg.Output
	}
	base := t.DownloadDir
	if base == "" {
		base = m.downloadDir
	}
	m.mu.RUnlock()

	switch status {
	case StatusDone, "完成(强合)", "完成(音频)":
		// 允许播放
	default:
		return "", fmt.Errorf("任务尚未完成，无法播放")
	}
	if p == "" {
		return "", fmt.Errorf("任务没有成品文件")
	}
	info, err := os.Stat(p)
	if err != nil || info.IsDir() {
		return "", fmt.Errorf("成品文件不存在（可能已被移动或删除）")
	}
	// 双保险：文件必须在 downloadDir 之下
	if r, err := filepath.Rel(base, p); err != nil || r == ".." || strings.HasPrefix(r, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("文件路径超出下载目录范围")
	}
	return p, nil
}

// ListFolders 扫描一层 + 二层子目录
// 与本地合并文件夹缓存共享 5s TTL 缓存。
func (m *TaskManager) ListFolders() []string {
	m.listCacheMu.Lock()
	if time.Since(m.listCacheAt) < listCacheTTL && m.listCacheFolds != nil {
		cached := m.listCacheFolds
		m.listCacheMu.Unlock()
		return cached
	}
	m.listCacheMu.Unlock()

	folders := []string{}
	entries, err := os.ReadDir(m.downloadDir)
	if err != nil {
		return folders
	}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		folders = append(folders, e.Name())
		subPath := filepath.Join(m.downloadDir, e.Name())
		subs, err := os.ReadDir(subPath)
		if err != nil {
			continue
		}
		for _, s := range subs {
			if !s.IsDir() || strings.HasPrefix(s.Name(), ".") {
				continue
			}
			folders = append(folders, e.Name()+"/"+s.Name())
		}
	}

	m.listCacheMu.Lock()
	m.listCacheFolds = folders
	m.listCacheAt = time.Now()
	m.listCacheMu.Unlock()
	return folders
}

// ============ 任务历史持久化（对齐 armv7l：JSON 文件，原子写） ============

// taskRecord 是任务的可序列化形式（剥离运行时字段：cfg/cancel/dl/startedAt）
type dbFile struct {
	MaxParallel     int            `json:"max_parallel"`
	RateLimitMB     int            `json:"rate_limit_mb"`
	ScheduleEnabled bool           `json:"schedule_enabled"`
	ScheduleRules   []ScheduleRule `json:"schedule_rules,omitempty"`
	Tasks           []taskRecord   `json:"tasks"`
}

type taskRecord struct {
	ID             string    `json:"id"`
	Name           string    `json:"name"`
	URL            string    `json:"url"`
	Status         string    `json:"status"`
	Log            string    `json:"log"`
	Cmd            string    `json:"cmd,omitempty"`
	OutputFile     string    `json:"output_file,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`

	// cfg 的关键字段，用于重启后重建 downloader.Config（断点续传）
	CfgURL         string `json:"cfg_url"`
	CfgOutput      string `json:"cfg_output"`
	CfgTempDir     string `json:"cfg_temp_dir"`
	CfgFingerprint string `json:"cfg_fingerprint"`
	CfgReferer     string `json:"cfg_referer,omitempty"`
	CfgUserAgent   string `json:"cfg_user_agent,omitempty"`

	// 对外可见字段：与 armv7l Python 版持久化同形，重启后中间件仍可读到
	DownloadDir  string            `json:"download_dir,omitempty"`
	TempDir      string            `json:"temp_dir,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	FolderTarget string            `json:"folder_target,omitempty"`
	AudioTarget  *AudioTarget      `json:"audio_target,omitempty"`
}

// saveTasks 把所有任务快照写盘（原子写：tmp + rename）。
// 调用方必须已持有合适的锁（或快照已拷贝），本函数不再加 m.mu。
// 在锁外执行文件 IO，避免持久化阻塞调度。
// saveMu 串行化：多个协程并发调 saveTasks 时只允许一个实际执行 IO，
// 避免重复 json.Marshal + WriteFile 浪费 CPU/IO（批量 Delete 时尤其明显）。
// 空 dbPath 时为 no-op。
func (m *TaskManager) saveTasks() {
	if m.dbPath == "" {
		return
	}
	m.saveMu.Lock()
	defer m.saveMu.Unlock()
	m.mu.RLock()
	// 拷贝一份快照，尽快释放锁
	records := make([]taskRecord, 0, len(m.tasks))
	for _, t := range m.tasks {
		records = append(records, taskRecord{
			ID: t.ID, Name: t.Name, URL: t.URL, Status: t.Status,
			Log: t.Log, Cmd: t.cmd, OutputFile: t.OutputFile,
			CreatedAt:      t.CreatedAt,
			IdempotencyKey: t.IdempotencyKey,
			CfgURL:         t.cfg.URL,
			CfgOutput:      t.cfg.Output,
			CfgTempDir:     t.cfg.TempDir,
			CfgFingerprint: t.cfg.Fingerprint,
			CfgReferer:     t.cfg.Referer,
			CfgUserAgent:   t.cfg.UserAgent,
			DownloadDir:    t.DownloadDir,
			TempDir:        t.TempDir,
			Headers:        t.Headers,
			FolderTarget:   t.FolderTarget,
			AudioTarget:    t.AudioTarget,
		})
	}
	// max_parallel + 全局限速 + 定时计划一并持久化到任务 JSON，重启后沿用用户设置
	maxParallel := m.maxParallel
	rateLimitMB := m.RateLimit()
	m.schedMu.Lock()
	schedEnabled, schedRules := m.schedEnabled, append([]ScheduleRule(nil), m.schedRules...)
	m.schedMu.Unlock()
	dbPath := m.dbPath
	m.mu.RUnlock()

	data, err := json.MarshalIndent(dbFile{
		MaxParallel:     maxParallel,
		RateLimitMB:     rateLimitMB,
		ScheduleEnabled: schedEnabled,
		ScheduleRules:   schedRules,
		Tasks:           records,
	}, "", "  ")
	if err != nil {
		log.Printf("[持久化] 序列化任务历史失败: %v", err)
		return
	}
	// 目录可能不存在（首次启动 / SD 卡被重新挂载），写前确保它存在。
	if err := os.MkdirAll(filepath.Dir(dbPath), 0755); err != nil {
		log.Printf("[持久化] 创建历史目录失败 %s: %v", filepath.Dir(dbPath), err)
		return
	}
	// 唯一临时文件：避免多实例指向同一 dbPath 时互相覆盖 .tmp
	tmp, err := os.CreateTemp(filepath.Dir(dbPath), ".tasks-*.tmp")
	if err != nil {
		log.Printf("[持久化] 创建临时文件失败: %v", err)
		return
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		_ = tmp.Close()
		if !committed {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		log.Printf("[持久化] 写入任务历史失败 %s: %v", tmpName, err)
		return
	}
	if err := tmp.Sync(); err != nil {
		log.Printf("[持久化] 刷盘任务历史失败 %s: %v", tmpName, err)
		return
	}
	if err := tmp.Close(); err != nil {
		log.Printf("[持久化] 关闭临时文件失败 %s: %v", tmpName, err)
		return
	}
	if err := os.Rename(tmpName, dbPath); err != nil {
		log.Printf("[持久化] 原子替换任务历史失败 %s -> %s: %v", tmpName, dbPath, err)
		return
	}
	committed = true
}

// SetMaxParallel 动态修改并发上限（下载/合并/音频转换共用）。
// 持久化到任务 JSON；改大后立即触发一次调度，把排队中的任务补进来。
func (m *TaskManager) SetMaxParallel(n int) {
	if n < 1 {
		n = 1
	}
	m.mu.Lock()
	m.maxParallel = n
	m.mu.Unlock()
	m.saveTasks() // 持久化
	go m.schedule()
}

// MaxParallel 返回当前并发上限（goroutine-safe）
func (m *TaskManager) MaxParallel() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.maxParallel
}

// SetRateLimit 动态设置全局限速（MB/s，0=不限速）。
// 立即生效到共享限速器并触发一次调度（限速值变化不影响调度，仅保证生效），
// 并持久化到任务 JSON。
func (m *TaskManager) SetRateLimit(mb int) {
	if mb < 0 {
		mb = 0
	}
	m.limitMu.Lock()
	m.limitMB = mb
	m.limitLimiter.SetRate(int64(mb) * 1024 * 1024)
	m.limitMu.Unlock()
	m.saveTasks() // 持久化
	go m.schedule()
}

// RateLimit 返回当前全局限速（MB/s，0=不限速；goroutine-safe）
func (m *TaskManager) RateLimit() int {
	m.limitMu.Lock()
	defer m.limitMu.Unlock()
	return m.limitMB
}

// LoadTasks 从 dbPath 加载任务历史（启动时调用）。
// 活跃状态（下载中/合并中/排队中）降级为"已中断"，可点恢复重启。
// 非活跃状态（已完成/失败/取消/暂停）原样保留。
func (m *TaskManager) LoadTasks() {
	if m.dbPath == "" {
		return
	}
	data, err := os.ReadFile(m.dbPath)
	if err != nil {
		// 文件不存在（首次启动）属正常，不报错
		return
	}
	var dbData dbFile
	if err := json.Unmarshal(data, &dbData); err != nil {
		// 损坏的 db：备份后丢弃，避免反复读坏文件
		bak := m.dbPath + ".corrupt"
		_ = os.Rename(m.dbPath, bak)
		return
	}
	// 兼容旧版：老文件是 `[]taskRecord` 纯数组，json.Unmarshal 进 dbFile 会失败
	//（"cannot unmarshal array into Go value of type server.dbFile"）。
	// 若外层失败，则尝试按纯任务数组解析。
	if dbData.Tasks == nil && dbData.MaxParallel == 0 {
		var oldRecords []taskRecord
		if err := json.Unmarshal(data, &oldRecords); err == nil {
			dbData.Tasks = oldRecords
		}
	}
	// max_parallel：优先用持久化的值；用户从未设置过（旧版或首次）则用当前环境变量默认
	if dbData.MaxParallel >= 1 {
		m.maxParallel = dbData.MaxParallel
	}
	// 全局限速：优先用持久化的值；用户从未设置过（旧版或首次）则保持默认不限速
	// 注意：此处不能调 SetRateLimit()——它内部会触发 saveTasks()，而此时任务尚未
	// 装入 m.tasks，会把刚读出来的历史文件原子写成一个空任务列表，导致每次启动
	// 都清空 tasks_history.json（第二次重启后记录彻底丢失、孤儿 _temp 被清理）。
	if dbData.RateLimitMB >= 0 {
		m.limitMu.Lock()
		m.limitMB = dbData.RateLimitMB
		m.limitLimiter.SetRate(int64(dbData.RateLimitMB) * 1024 * 1024)
		m.limitMu.Unlock()
	}
	// 定时计划：恢复规则后启动评估循环（goroutine 只启一次）。
	//schedApplied 初始化为空；首个 tick 会按当前时刻评估应生效的规则。
	m.schedMu.Lock()
	m.schedEnabled = dbData.ScheduleEnabled
	if len(dbData.ScheduleRules) > 0 {
		m.schedRules = append([]ScheduleRule(nil), dbData.ScheduleRules...)
	}
	m.schedMu.Unlock()
	m.startScheduleLoop()
	m.mu.Lock()
	// 按 createdAt 升序恢复，再反转入 order（最新在前）
	for _, r := range dbData.Tasks {
		t := &Task{
			ID: r.ID, Name: r.Name, URL: r.URL, Status: r.Status,
			Log: r.Log, cmd: r.Cmd, OutputFile: r.OutputFile,
			CreatedAt:      r.CreatedAt,
			IdempotencyKey: r.IdempotencyKey,
			DownloadDir:    r.DownloadDir, TempDir: r.TempDir,
			Headers: r.Headers, FolderTarget: r.FolderTarget,
			AudioTarget: r.AudioTarget,
		}
		// 重建 cfg（用于恢复/强合）
		t.cfg = downloader.DefaultConfig()
		t.cfg.URL = r.CfgURL
		t.cfg.Output = r.CfgOutput
		t.cfg.TempDir = r.CfgTempDir
		t.cfg.Fingerprint = r.CfgFingerprint
		t.cfg.Referer = r.CfgReferer
		t.cfg.UserAgent = r.CfgUserAgent
		t.cfg.FFmpegPath = m.ffmpegPath
		// 活跃状态降级：重启后无法续跑正在进行的 ctx，标记为中断
		if t.Status == StatusDownload || t.Status == StatusMerge || t.Status == StatusQueued {
			t.Status = StatusFailed
			t.Log = "系统重启导致中断，可点恢复"
		}
		m.tasks[t.ID] = t
		// 重建幂等索引：重启后同 key 仍不会重复建任务。
		// 若同 key 有多条（历史遗留），仅保留最新一条的映射。
		if t.IdempotencyKey != "" {
			m.idemIndex[t.IdempotencyKey] = t.ID
		}
	}
	// order 按创建时间倒序
	m.order = m.order[:0]
	for id := range m.tasks {
		m.order = append(m.order, id)
	}
	// 反转使最新在前（记录是任意顺序，按 CreatedAt 排）
	for i, j := 0, len(m.order)-1; i < j; i, j = i+1, j-1 {
		m.order[i], m.order[j] = m.order[j], m.order[i]
	}
	// 用 CreatedAt 稳定排序
	type kv struct {
		id string
		ts time.Time
	}
	tmp := make([]kv, len(m.order))
	for i, id := range m.order {
		tmp[i] = kv{id, m.tasks[id].CreatedAt}
	}
	for i := 0; i < len(tmp); i++ {
		for j := i + 1; j < len(tmp); j++ {
			if tmp[j].ts.After(tmp[i].ts) {
				tmp[i], tmp[j] = tmp[j], tmp[i]
			}
		}
	}
	for i := range m.order {
		m.order[i] = tmp[i].id
	}
	m.mu.Unlock()

	// 立即将加载后的状态（含活跃任务降级）写回磁盘，保证文件与内存一致，
	// 避免启动阶段到下一次状态变更之间文件处于被清空的状态。
	m.saveTasks()
}

// CleanupOrphanTempDirs 启动时清理无任务对应的 _temp 目录（对齐 armv7l）。
// 留下的活跃任务 temp_dir 不清，避免误删正在用的分片。
func (m *TaskManager) CleanupOrphanTempDirs() int {
	entries, err := os.ReadDir(m.downloadDir)
	if err != nil {
		return 0
	}
	m.mu.RLock()
	active := map[string]bool{}
	for _, t := range m.tasks {
		if t.cfg.TempDir != "" {
			active[filepath.Base(t.cfg.TempDir)] = true
		}
	}
	m.mu.RUnlock()
	cleaned := 0
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || !strings.HasSuffix(name, "_temp") {
			continue
		}
		if active[name] {
			continue
		}
		_ = os.RemoveAll(filepath.Join(m.downloadDir, name))
		cleaned++
	}
	return cleaned
}
