package server

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// Server Web 服务
type Server struct {
	tm  *TaskManager
	cfg Config
	mux *http.ServeMux

	// indexHTML 启动时一次性把 templates/index.html 读到内存，handler 直接 w.Write
	// 避免每次请求都 ReadFile 重新读 embed FS（armv7l 上 embed FS 走 mmap 读但仍有 syscall）
	indexHTML []byte

	// streams 在线播放代理的每任务状态（拉流客户端 + media playlist 缓存）
	streamMu sync.Mutex
	streams  map[string]*streamState
}

// Config Web 服务配置
type Config struct {
	Port        string
	DownloadDir string
	TempBaseDir string
	FFmpegPath  string
	Fingerprint string
	MaxParallel int
	WebUser     string
	WebPass     string
	// DBPath 任务历史持久化路径（JSON 文件），空则不持久化
	DBPath string
	// TemplatesFS 前端静态资源（embed 进二进制）
	TemplatesFS embed.FS
}

// New 创建 Web 服务
func New(cfg Config) *Server {
	tm := NewTaskManager(
		cfg.MaxParallel, cfg.DownloadDir, cfg.TempBaseDir,
		cfg.FFmpegPath, cfg.Fingerprint, cfg.DBPath,
	)
	// 启动时加载任务历史：活跃状态降为"已中断"，非活跃保留
	tm.LoadTasks()
	// 清理无任务对应的孤儿 _temp 目录
	if n := tm.CleanupOrphanTempDirs(); n > 0 {
		log.Printf("[启动清理] 清理了 %d 个残留临时目录", n)
	}
	s := &Server{tm: tm, cfg: cfg, mux: http.NewServeMux(), streams: map[string]*streamState{}}
	// 启动时一次性把首页 HTML 读到内存缓存，避免每次请求都 ReadFile
	if data, err := cfg.TemplatesFS.ReadFile("templates/index.html"); err == nil {
		s.indexHTML = data
	} else {
		log.Printf("[警告] 加载 templates/index.html 失败: %v", err)
	}
	s.routes()
	return s
}

// routes 注册所有路由（API 对齐原 Flask 版）
func (s *Server) routes() {
	// 静态首页（embed 的 templates/index.html）
	s.mux.HandleFunc("/", s.withAuth(s.index))

	// 前端静态资源（Plyr 播放器 CSS/JS/SVG sprite，embed 进二进制，离线可用）
	s.mux.HandleFunc("/assets/", s.withAuth(s.assetHandler))

	// 任务管理
	s.mux.HandleFunc("/api/tasks", s.withAuth(s.tasksHandler))
	s.mux.HandleFunc("/api/task/", s.withAuth(s.taskActionHandler)) // /api/task/{id} 和 /api/task/{id}/debug
	s.mux.HandleFunc("/api/clear", s.withAuth(s.clearHandler))
	s.mux.HandleFunc("/api/clear-selected", s.withAuth(s.clearSelectedHandler))

	// 全局状态（活跃 worker 数 / 排队数 / 当前总速度 / 历史峰值）
	// 前端 status dock 轮询这个，轻量、不返回任务列表
	s.mux.HandleFunc("/api/stats", s.withAuth(s.statsHandler))
	s.mux.HandleFunc("/api/max_parallel", s.withAuth(s.maxParallelHandler))
	s.mux.HandleFunc("/api/rate_limit", s.withAuth(s.rateLimitHandler))
	s.mux.HandleFunc("/api/schedule", s.withAuth(s.scheduleHandler))

	// 文件浏览
	s.mux.HandleFunc("/api/folders", s.withAuth(s.foldersHandler))
	s.mux.HandleFunc("/api/browse", s.withAuth(s.browseHandler))

	// 点播播放：按任务 ID 提供已完成任务的成品文件（支持 Range，进度条拖动可用）
	s.mux.HandleFunc("/api/media/", s.withAuth(s.mediaHandler))

	// 在线播放（边下边播）：重写源站 m3u8 + 分片代理（有缓存读缓存，miss 拉源站并落盘）
	s.mux.HandleFunc("/api/stream/", s.withAuth(s.streamHandler))

	// 创建下载任务（与 Flask /down 完全兼容）
	s.mux.HandleFunc("/down", s.withAuth(s.downHandler))

	// 本地缓存合并（复用 /downloads 下的 .ts 分片，不重新下载）
	s.mux.HandleFunc("/local_merge", s.withAuth(s.localMergeHandler))

	// 音频提取（ffmpeg 把视频转 .m4a，与 armv7l Python 版同形）
	s.mux.HandleFunc("/api/audio_extract", s.withAuth(s.audioExtractHandler))

	// 健康检查
	s.mux.HandleFunc("/health", s.healthHandler)
	s.mux.HandleFunc("/ready", s.readyHandler)
}

// statsHandler GET /api/stats — 全局状态快照（status dock 用）
func (s *Server) statsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, s.tm.Stats())
}

// maxParallelHandler GET/PUT /api/max_parallel — 读取或修改并发上限
// 读：返回当前值；写：FormValue("value") 或 JSON body {"value":n} 设置并持久化。
func (s *Server) maxParallelHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, map[string]int{"max_parallel": s.tm.MaxParallel()})
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	valueStr := ""
	if r.FormValue("value") != "" {
		valueStr = r.FormValue("value")
	} else if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var body struct {
			Value int `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			valueStr = strconv.Itoa(body.Value)
		}
	}
	v, err := strconv.Atoi(strings.TrimSpace(valueStr))
	if err != nil || v < 1 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "value 必须是 >=1 的整数"})
		return
	}
	s.tm.SetMaxParallel(v)
	writeJSON(w, http.StatusOK, map[string]int{"max_parallel": s.tm.MaxParallel()})
}

// rateLimitHandler GET/PUT /api/rate_limit — 读取或修改全局限速（MB/s，0=不限速）
// 读：返回当前值；写：FormValue("value") 或 JSON body {"value":n} 设置并持久化。
func (s *Server) rateLimitHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, http.StatusOK, map[string]int{"rate_limit_mb": s.tm.RateLimit()})
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	valueStr := ""
	if r.FormValue("value") != "" {
		valueStr = r.FormValue("value")
	} else if strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var body struct {
			Value int `json:"value"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			valueStr = strconv.Itoa(body.Value)
		}
	}
	v, err := strconv.Atoi(strings.TrimSpace(valueStr))
	if err != nil || v < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "value 必须是 >=0 的整数（0=不限速）"})
		return
	}
	s.tm.SetRateLimit(v)
	writeJSON(w, http.StatusOK, map[string]int{"rate_limit_mb": s.tm.RateLimit()})
}

// scheduleHandler GET/POST(PUT) /api/schedule — 全局定时计划
// 读：返回 {enabled, rules, applied, applied_desc}；
// 写：JSON body {"enabled":bool,"rules":[{time,action,limit_kb}]}，校验后持久化并立即生效。
func (s *Server) scheduleHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		enabled, rules, applied := s.tm.GetSchedule()
		desc := ""
		if enabled {
			desc = describeRule(s.tm.currentRule())
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"enabled": enabled, "rules": rules, "applied": applied, "applied_desc": desc,
		})
		return
	}
	if r.Method != http.MethodPost && r.Method != http.MethodPut {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		Enabled bool           `json:"enabled"`
		Rules   []ScheduleRule `json:"rules"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求体不是合法 JSON"})
		return
	}
	if err := s.tm.SetSchedule(body.Enabled, body.Rules); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	enabled, rules, applied := s.tm.GetSchedule()
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"enabled": enabled, "rules": rules, "applied": applied,
	})
}

// ListenAndServe 启动 HTTP 服务
func (s *Server) ListenAndServe() error {
	addr := ":" + s.cfg.Port
	log.Printf("Flask 服务启动，监听端口: %s", s.cfg.Port)
	if s.cfg.WebUser == "" {
		log.Printf("Basic Auth 未启用")
	} else {
		log.Printf("Basic Auth 已启用，用户: %s", s.cfg.WebUser)
	}
	return http.ListenAndServe(addr, s.loggerMiddleware(s.mux))
}

// ============= 中间件 =============

// withAuth 包装需要鉴权的 handler
func (s *Server) withAuth(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.WebUser != "" || s.cfg.WebPass != "" {
			user, pass, ok := r.BasicAuth()
			if !ok || user != s.cfg.WebUser || pass != s.cfg.WebPass {
				w.Header().Set("WWW-Authenticate", `Basic realm="DDM3U8"`)
				http.Error(w, "Unauthorized", http.StatusUnauthorized)
				return
			}
		}
		h(w, r)
	}
}

// loggerMiddleware 简单访问日志
func (s *Server) loggerMiddleware(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		log.Printf("%s %s", r.Method, r.URL.Path)
		h.ServeHTTP(w, r)
	})
}

// ============= 路由 handler =============

// index 首页（返回 embed 的 templates/index.html）
// 用启动时缓存的 indexHTML 直接写，避免每次 ReadFile
func (s *Server) index(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/index.html" {
		http.NotFound(w, r)
		return
	}
	if s.indexHTML == nil {
		http.Error(w, "template not loaded", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Write(s.indexHTML)
}

// healthHandler /health
func (s *Server) healthHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// readyHandler /ready
func (s *Server) readyHandler(w http.ResponseWriter, r *http.Request) {
	ffmpegOk := s.checkFFmpeg()
	dlDirOk := s.checkDownloadDir()
	ready := ffmpegOk && dlDirOk
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]interface{}{
		"ready":           ready,
		"phase":           "running",
		"ffmpeg_ready":    ffmpegOk,
		"download_core":   "ddm3u8-go (uTLS)",
		"downloads_ready": dlDirOk,
		"db_loaded":       true,
		"errors":          []string{},
	})
}

func (s *Server) checkFFmpeg() bool {
	if s.cfg.FFmpegPath == "" {
		return false
	}
	_, err := os.Stat(s.cfg.FFmpegPath)
	if err == nil {
		return true
	}
	// 在 PATH 里找
	for _, p := range strings.Split(os.Getenv("PATH"), ":") {
		if _, err := os.Stat(p + "/" + s.cfg.FFmpegPath); err == nil {
			return true
		}
	}
	return false
}

func (s *Server) checkDownloadDir() bool {
	info, err := os.Stat(s.cfg.DownloadDir)
	return err == nil && info.IsDir()
}

// tasksHandler GET /api/tasks
func (s *Server) tasksHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	writeJSON(w, http.StatusOK, s.tm.Snapshot())
}

// taskActionHandler POST /api/task/{id} {action: cancel/delete}
//
//	GET  /api/task/{id}/debug
func (s *Server) taskActionHandler(w http.ResponseWriter, r *http.Request) {
	// path 形如 /api/task/{id} 或 /api/task/{id}/debug
	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) < 3 {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	id := parts[2]

	// 子路径: /debug
	if len(parts) >= 4 && parts[3] == "debug" {
		t, ok := s.tm.Get(id)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "任务不存在"})
			return
		}
		// 脱敏：Cookie 只显示前 20 字符（与 armv7l Python 版 /api/task/{id}/debug 行为一致）
		t.Headers = MaskCookieInHeaders(t.Headers)
		writeJSON(w, http.StatusOK, t)
		return
	}

	// DELETE 动作：等同 POST action=delete（REST 语义；此前 DELETE 会静默返回 200 空响应）
	if r.Method == http.MethodDelete {
		if s.tm.Delete(id) {
			w.WriteHeader(http.StatusOK)
		} else {
			http.Error(w, "cannot delete", http.StatusBadRequest)
		}
		return
	}

	// POST 动作
	if r.Method == http.MethodPost {
		var body struct {
			Action string `json:"action"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch body.Action {
		case "pause": // 暂停：保留缓存，可断点恢复
			if s.tm.Pause(id) {
				w.WriteHeader(http.StatusOK)
			} else {
				http.Error(w, "cannot pause", http.StatusBadRequest)
			}
		case "cancel": // 取消：清理缓存
			if s.tm.Cancel(id) {
				w.WriteHeader(http.StatusOK)
			} else {
				http.Error(w, "cannot cancel", http.StatusBadRequest)
			}
		case "resume": // 恢复/重新执行
			if s.tm.Resume(id) {
				w.WriteHeader(http.StatusOK)
			} else {
				http.Error(w, "cannot resume", http.StatusBadRequest)
			}
		case "merge": // 强合：复用已下载的分片重新合并
			if s.tm.Merge(id) {
				w.WriteHeader(http.StatusOK)
			} else {
				http.Error(w, "cannot merge", http.StatusBadRequest)
			}
		case "delete":
			if s.tm.Delete(id) {
				w.WriteHeader(http.StatusOK)
			} else {
				http.Error(w, "cannot delete", http.StatusBadRequest)
			}
		case "delete_file": // 删除成品文件 + 任务记录（前端删除按钮，二次确认后）
			size, err := s.tm.DeleteFile(id)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusOK, map[string]interface{}{"deleted": true, "size": size})
		default:
			http.Error(w, "unknown action", http.StatusBadRequest)
		}
		return
	}

	// 其余方法（GET/PUT 等）此前会静默返回 200 空响应，显式 405
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
}

// clearHandler POST /api/clear 清除所有非活跃任务
func (s *Server) clearHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	n := s.tm.Clear()
	w.WriteHeader(http.StatusOK)
	_ = n
}

// clearSelectedHandler POST /api/clear-selected {ids:[]}
func (s *Server) clearSelectedHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	var body struct {
		IDs []string `json:"ids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	deleted := 0
	for _, id := range body.IDs {
		if s.tm.Delete(id) {
			deleted++
		}
	}
	writeJSON(w, http.StatusOK, map[string]int{"deleted": deleted})
}

// foldersHandler GET /api/folders
func (s *Server) foldersHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"folders": s.tm.ListFolders(),
	})
}

// browseHandler GET /api/browse?dir=<相对 downloads 的路径>
// 返回指定目录下的子目录与视频文件，供音频提取手动浏览选择（可多选）。
func (s *Server) browseHandler(w http.ResponseWriter, r *http.Request) {
	dir := strings.TrimSpace(r.URL.Query().Get("dir"))
	dirs, files, err := s.tm.BrowseDir(dir)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"dir":   dir,
		"dirs":  dirs,
		"files": files,
	})
}

// assetHandler GET /assets/{name} — 前端静态资源（Plyr 播放器文件）。
// 白名单校验 + embed FS 直读，离线可用（不依赖 cdn.plyr.io）。
func (s *Server) assetHandler(w http.ResponseWriter, r *http.Request) {
	name := strings.TrimPrefix(r.URL.Path, "/assets/")
	var ctype string
	switch name {
	case "plyr.css":
		ctype = "text/css; charset=utf-8"
	case "plyr.polyfilled.min.js":
		ctype = "application/javascript; charset=utf-8"
	case "hls.min.js":
		ctype = "application/javascript; charset=utf-8"
	case "plyr.svg":
		ctype = "image/svg+xml"
	default:
		http.NotFound(w, r)
		return
	}
	data, err := fs.ReadFile(s.cfg.TemplatesFS, "templates/"+name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", ctype)
	// 内容随二进制固定，缓存一天；升级后 URL 不变，浏览器侧强制刷新即可
	w.Header().Set("Cache-Control", "public, max-age=86400")
	w.Write(data)
}

// mediaHandler GET /api/media/{taskId} — 点播已完成任务的成品文件。
// http.ServeFile 自带 Range 支持：进度条拖动 / 断点重试 / iOS Safari 空气播放都可用。
// 同源接口（页面与媒体同 host:port），经 Cloudflare Tunnel / Tailscale / 局域网 IP 访问
// 时浏览器请求的 host 与页面一致，无跨域问题，前端用相对路径引用即可。
func (s *Server) mediaHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "仅支持 GET"})
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/api/media/")
	// 任务 ID 是 uuid 前 8 位（字母数字），杜绝任何路径拼接风险
	if id == "" || strings.ContainsAny(id, "/\\") || !taskIdRe.MatchString(id) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "无效的任务 ID"})
		return
	}
	path, err := s.tm.MediaPath(id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	// inline 播放（不触发下载弹窗）；文件名 UTF-8 编码兼容中文
	w.Header().Set("Content-Disposition", mime.FormatMediaType("inline", map[string]string{"filename": filepath.Base(path)}))
	http.ServeFile(w, r, path)
}

// downHandler POST /down 创建下载任务
// 同时支持 form-urlencoded / multipart-form-data（前端 + curl 习惯）和
// application/json（容器 API 调用习惯）两种 body：
//
//	url, name, referer, origin, cookie, user_agent, custom_headers, sub_path
func (s *Server) downHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// 1) 优先按 form 解析（兼容 Flask 原版 + curl + 前端表单）
	_ = r.ParseForm()
	// 2) 如果 form 解析没拿到 url，尝试按 JSON 解析（容器 API 调用常用 application/json；
	//    Flask 用 request.form 不会读 JSON，所以 Go 这边补上这一支，避免外部 API 客户端
	//    传 JSON body 时报"URL不能为空"）。JSON 解析失败则不报错（继续走 form 路径，body 已消耗也不影响）
	jsonFallback := map[string]string{}
	if r.FormValue("url") == "" && strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") {
		var body map[string]interface{}
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			for k, v := range body {
				if s, ok := v.(string); ok {
					jsonFallback[k] = s
				}
			}
		}
	}
	// get 优先读 form（兼容 Flask），form 没值时回退 JSON
	get := func(key string) string {
		if v := strings.TrimSpace(r.FormValue(key)); v != "" {
			return v
		}
		return jsonFallback[key]
	}

	urlText := get("url")
	if urlText == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "URL不能为空"})
		return
	}

	urls := extractM3U8URLs(urlText)
	if len(urls) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "没有识别到有效的 m3u8 链接"})
		return
	}

	rawName := get("name")
	if rawName == "" {
		rawName = "video"
	}
	referer := get("referer")
	if referer == "https://" {
		referer = ""
	}
	origin := get("origin")
	cookie := sanitizeCookie(get("cookie"))
	ua := get("user_agent")
	if ua == "" {
		ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
	}
	customHeaders := get("custom_headers")
	subPath := get("sub_path")

	// 子路径处理（防目录遍历）
	downloadDir := s.cfg.DownloadDir
	if subPath != "" {
		subPath = filepathBase(subPath)
		if subPath != "" {
			downloadDir = downloadDir + "/" + subPath
		}
	}
	_ = os.MkdirAll(downloadDir, 0755)

	// 组装 headers
	headers := map[string]string{
		"User-Agent": ua,
		"Referer":    referer,
		"Origin":     origin,
		"Cookie":     cookie,
	}
	// 自定义头（每行 Key:Value）
	for _, line := range strings.Split(customHeaders, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		idx := strings.Index(line, ":")
		if idx <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:idx])
		val := strings.TrimSpace(line[idx+1:])
		headers[key] = val
	}

	// 创建任务
	created := 0
	reused := 0
	// 并发数（前端传入，默认3，范围1-10；非限制资源可手动调高）
	concurrency := 3
	if c := strings.TrimSpace(get("concurrency")); c != "" {
		if n, err := strconv.Atoi(c); err == nil && n >= 1 && n <= 10 {
			concurrency = n
		}
	}
	// TLS 指纹（前端传入，默认 chrome，可选 safari/firefox）
	fingerprint := strings.TrimSpace(get("fingerprint"))
	if fingerprint != "" && fingerprint != "chrome" && fingerprint != "safari" && fingerprint != "firefox" {
		fingerprint = "" // 非法值置空，用默认
	}
	// paused=1：创建即暂停，不启动下载（用户从网页点"恢复"才开始）。
	// 不传或传其他值一律照常直接下载，保持原有行为不变。
	paused := get("paused") == "1" || strings.EqualFold(get("paused"), "true")
	// idempotency_key：同一个 key 只保留一个任务；油猴脚本传归一化后的 URL，
	// 服务端挡住重复推送。为空时不启用去重（兼容网页前端和老客户端）。
	idemKey := strings.TrimSpace(get("idempotency_key"))
	taskIDs := make([]string, 0, len(urls))
	for i, u := range urls {
		name := rawName
		if len(urls) > 1 {
			name = fmt.Sprintf("%s_%02d", rawName, i+1)
		}
		// 单 key 对多 URL 时拼接序号，避免多个任务共用一把锁
		key := idemKey
		if key != "" && len(urls) > 1 {
			key = fmt.Sprintf("%s#%d", key, i+1)
		}
		id, wasCreated := s.tm.CreateWithDirEx(u, name, headers, downloadDir, concurrency, fingerprint, key, paused)
		taskIDs = append(taskIDs, id)
		if wasCreated {
			created++
		} else {
			reused++
		}
	}

	msg := fmt.Sprintf("已创建 %d 个任务", created)
	if reused > 0 {
		msg = fmt.Sprintf("已创建 %d 个任务，%d 个已存在（复用）", created, reused)
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message": msg, "created": created, "reused": reused, "task_ids": taskIDs, "paused": paused,
	})
}

// sanitizeCookie 清洗用户粘贴的 Cookie 字符串
// 支持任意格式输入（开发者工具整段复制、Set-Cookie 散行、纯 KV 等），
// 只保留 name=value 对，丢弃 Cookie/Set-Cookie 标头前缀和 Path/Domain/Expires 等属性。
// 例：
//
//	 "Cookie: cf_clearance=xxx; Path=/; HttpOnly; _cf_bm=yyy; Secure"
//	-> "cf_clearance=xxx; _cf_bm=yyy"
func sanitizeCookie(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	// 去掉可能的 "Cookie:" / "cookie:" / "Set-Cookie:" 前缀
	for _, p := range []string{"set-cookie:", "cookie:"} {
		if strings.HasPrefix(strings.ToLower(raw), p) {
			raw = strings.TrimSpace(raw[len(p):])
			break
		}
	}
	// 同时按 `;` 与换行切分，兼容多行粘贴
	raw = strings.ReplaceAll(raw, "\r", "\n")
	parts := strings.FieldsFunc(raw, func(r rune) bool {
		return r == ';' || r == '\n'
	})

	// Cookie 属性 key（大小写不敏感），出现则丢弃整个 pair
	dropAttrs := map[string]struct{}{
		"path": {}, "domain": {}, "expires": {}, "max-age": {},
		"samesite": {}, "httponly": {}, "secure": {}, "comment": {},
		"version": {}, "priority": {},
	}

	type kv struct{ k, v string }
	seen := map[string]struct{}{}
	var pairs []kv
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		eq := strings.Index(p, "=")
		if eq <= 0 { // 没有 '=' 或 key 为空 → 像 HttpOnly/Secure 这种 flag，丢弃
			continue
		}
		k := strings.TrimSpace(p[:eq])
		v := strings.TrimSpace(p[eq+1:])
		if k == "" || v == "" {
			continue
		}
		lk := strings.ToLower(k)
		if _, drop := dropAttrs[lk]; drop {
			continue
		}
		if _, dup := seen[k]; dup {
			continue // 同名 cookie 取第一次出现的
		}
		seen[k] = struct{}{}
		pairs = append(pairs, kv{k, v})
	}
	out := make([]string, 0, len(pairs))
	for _, p := range pairs {
		out = append(out, p.k+"="+p.v)
	}
	return strings.Join(out, "; ")
}

// localMergeHandler POST /local_merge {folder_name}
// 扫描 /downloads/{folder_name} 下的 .ts 分片，创建一个"本地缓存合并"任务
// 复用已有分片，不重新下载。用于下载中断/失败后用残留的 .ts 缓存重新合并。
func (s *Server) localMergeHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "表单解析失败"})
		return
	}
	folderName := strings.TrimSpace(r.FormValue("folder_name"))
	if folderName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请先选择缓存文件夹"})
		return
	}
	// 安全解析子路径（防目录遍历）
	folderPath, ok := safeSubPath(s.cfg.DownloadDir, folderName)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "非法的文件夹路径"})
		return
	}
	info, err := os.Stat(folderPath)
	if err != nil || !info.IsDir() {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "文件夹不存在: " + folderName})
		return
	}
	// 用文件夹最后一段作为输出文件名
	id := s.tm.CreateLocalMerge(folderPath, filepathBase(folderName))
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message": "已创建本地合并任务",
		"id":      id,
	})
}

// audioExtractHandler POST /api/audio_extract {files:[{path:"..."}, ...]}
// 调用 ffmpeg 把视频转成 .m4a；与 armv7l Python 版 /api/audio_extract 同形。
func (s *Server) audioExtractHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	// 优先按 form 解析（兼容 Flask 版）
	_ = r.ParseForm()
	body := map[string]interface{}{}
	if r.Header.Get("Content-Type") != "" && !strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") && !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
		_ = json.NewDecoder(r.Body).Decode(&body)
	}
	// form 模式：files 是 JSON 字符串
	filesRaw := r.FormValue("files")
	var files []map[string]string
	if filesRaw != "" {
		_ = json.Unmarshal([]byte(filesRaw), &files)
	}
	if len(files) == 0 {
		// JSON 模式：files 直接是数组
		if v, ok := body["files"].([]interface{}); ok {
			for _, item := range v {
				if m, ok := item.(map[string]interface{}); ok {
					if p, ok := m["path"].(string); ok {
						files = append(files, map[string]string{"path": p})
					}
				}
			}
		}
	}
	if len(files) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "未选择任何视频文件"})
		return
	}

	created := 0
	for _, f := range files {
		relPath := strings.TrimSpace(f["path"])
		if relPath == "" {
			continue
		}
		// 安全解析（防目录遍历）
		inputPath, ok := safeSubPath(s.cfg.DownloadDir, relPath)
		if !ok {
			continue
		}
		info, err := os.Stat(inputPath)
		if err != nil || info.IsDir() {
			continue
		}
		// 输出：同目录、扩展名 .m4a
		baseName := strings.TrimSuffix(filepath.Base(inputPath), filepath.Ext(inputPath))
		dir := filepath.Dir(inputPath)
		outputName := baseName + ".m4a"
		var outputPath string
		if dir == s.cfg.DownloadDir || dir == "." {
			outputPath = filepath.Join(s.cfg.DownloadDir, outputName)
		} else {
			rel, _ := filepath.Rel(s.cfg.DownloadDir, dir)
			outputPath = filepath.Join(s.cfg.DownloadDir, rel, outputName)
		}
		s.tm.CreateAudioExtract(inputPath, outputPath, s.cfg.FFmpegPath)
		created++
	}
	if created == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "没有有效的视频文件可转换"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message": fmt.Sprintf("已创建 %d 个音频提取任务", created),
		"created": created,
	})
}

// ============= 工具函数 =============

// writeJSON 写 JSON 响应
func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// filepathBase 取路径 basename（防目录遍历）
func filepathBase(p string) string {
	p = strings.TrimSpace(p)
	p = strings.Trim(p, "/\\")
	parts := strings.Split(p, "/")
	if len(parts) == 0 {
		return ""
	}
	last := strings.TrimSpace(parts[len(parts)-1])
	if last == "." || last == ".." {
		return ""
	}
	return last
}

// safeSubPath 把用户传入的子路径解析为相对 rootDir 的安全绝对路径
// 允许多层（如 "movie1/sub"），但禁止任何 .. 逃逸和绝对路径
// 返回 (绝对路径, ok)；不安全则 ok=false
func safeSubPath(rootDir, sub string) (string, bool) {
	sub = strings.TrimSpace(sub)
	sub = strings.Trim(sub, "/\\")
	if sub == "" || sub == "." || sub == ".." {
		return "", false
	}
	// 逐段过滤，剔除 . / .. / 空段
	parts := strings.Split(sub, "/")
	clean := make([]string, 0, len(parts))
	for _, seg := range parts {
		seg = strings.TrimSpace(seg)
		if seg == "" || seg == "." || seg == ".." {
			continue
		}
		if strings.ContainsAny(seg, `<>:"|?*`) {
			return "", false
		}
		clean = append(clean, seg)
	}
	if len(clean) == 0 {
		return "", false
	}
	joined := filepath.Clean(filepath.Join(rootDir, strings.Join(clean, "/")))
	root := filepath.Clean(rootDir)
	// 必须严格位于 rootDir 之下（不允许 == root）
	if joined == root || !strings.HasPrefix(joined, root+string(filepath.Separator)) {
		return "", false
	}
	return joined, true
}

// extractM3U8URLs 从文本中提取所有 m3u8 链接
// 兼容多种粘贴格式：
//   - 每行一个 URL
//   - 空格/Tab 分隔
//   - 多个 URL 直接连在一起无分隔符（如 https://a.m3u8https://b.m3u8）
//   - URL 外带反引号、引号、括号等
//   - URL 带 query string（如 video.m3u8?token=xxx）
var m3u8URLRe = regexp.MustCompile(`https?://[^\s'"` + "`" + `\)\}\]]*?\.m3u8(?:[?#][^\s'"` + "`" + `\)\}\]]*)?`)

// taskIdRe 任务 ID 白名单：uuid 前 8 位（字母数字），用于 /api/media/{id}
var taskIdRe = regexp.MustCompile(`^[0-9a-fA-F]{8}$`)

func extractM3U8URLs(text string) []string {
	urls := []string{}
	seen := map[string]bool{}
	for _, m := range m3u8URLRe.FindAllString(text, -1) {
		u := strings.Trim(m, "`")
		if !seen[u] {
			seen[u] = true
			urls = append(urls, u)
		}
	}
	return urls
}

// 引入 io/fs 用于 embed
var _ fs.FS = (fs.FS)(nil)

// 引入 strconv（防止编译报"imported but not used"如果某分支用不到）
var _ = strconv.Atoi
