package downloader

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/pelico/DDM3U8-go/internal/m3u8"
)

// StreamClient 在线播放（边下边播）专用的拉流客户端。
// 与 Downloader 共享同一套底层能力：uTLS 指纹 HTTP client、重试、
// 自定义 header、限速、AES-128 解密——保证代理拉分片时的"人设"与
// 正式下载完全一致，CDN 侧看到的是同一类请求，不会因为换了 UA/指纹被单独封锁。
//
// 与下载流程的差异：StreamClient 把分片拉到内存（解密后）交给调用方落盘，
// 由 server 代理层负责缓存文件管理（seg_00000.ts 命名与下载器一致，
// 在线播过的分片会被正式下载断点续传复用）。
//
// 并发安全：底层 transport/doWithRetry 可并发；key/block 缓存由内部 mu 保护。
// 单个任务建议共用一个 StreamClient（server 代理层按任务缓存实例）。
type StreamClient struct {
	d *Downloader

	mu        sync.Mutex
	block     cipher.Block // 当前解密 cipher（按 key URI 缓存，key 轮换只支持最后一把，与下载器行为一致）
	keyURI    string
	blockInit bool // 区分"还没拉过 key"与"key 拉取失败过"
}

// NewStreamClient 创建在线播放拉流客户端。cfg 至少要有 URL/Headers/UA/Referer/指纹。
// log 传 nil 则静默。
func NewStreamClient(cfg Config, log func(format string, v ...interface{})) *StreamClient {
	return &StreamClient{d: New(cfg, log)}
}

// EnsureClient 构建（或复用）uTLS HTTP client。重复调用无害。
func (s *StreamClient) EnsureClient() error {
	return s.d.buildClient()
}

// FetchPlaylist 拉取并解析 m3u8（相对 URI 已按 url 解析为绝对地址）。
func (s *StreamClient) FetchPlaylist(ctx context.Context, url string) (*m3u8.Playlist, error) {
	return s.d.fetchPlaylist(ctx, url)
}

// CipherFor 返回解密用的 cipher.Block；method 非 AES-128 时返回 nil（明文流）。
// key 只拉一次并缓存，key 轮换流（多把 key）与下载器一样只支持最后一把。
func (s *StreamClient) CipherFor(ctx context.Context, uri, method string) (cipher.Block, error) {
	if method != "AES-128" || uri == "" {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.blockInit && s.keyURI == uri {
		return s.block, nil
	}
	key, err := s.d.fetchKey(ctx, uri)
	if err != nil {
		return nil, err
	}
	if len(key) != 16 {
		return nil, fmt.Errorf("AES key 长度异常: %d bytes", len(key))
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	s.block, s.keyURI, s.blockInit = block, uri, true
	return block, nil
}

// FetchSegment 拉取单个分片并解密，返回明文数据（不落盘）。
// br 为 byte-range 分片的范围（nil 表示整片）；block/fixedIV 与下载器语义一致：
// block 为 nil 则不解密；fixedIV 为空时用 segIndex 低 8 位构造 IV。
func (s *StreamClient) FetchSegment(ctx context.Context, segURL string, br *m3u8.ByteRange, block cipher.Block, fixedIV []byte, segIndex int) ([]byte, error) {
	// 与 downloadFile 相同的超时策略：abuse 场景超时翻倍，封顶 300s
	segTimeout := s.d.cfg.Timeout
	if atomic.LoadInt32(&s.d.abuseFails) > 0 {
		segTimeout *= 2
		if segTimeout > abuseTimeoutCap {
			segTimeout = abuseTimeoutCap
		}
	}
	ctx, cancel := context.WithTimeout(ctx, segTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", segURL, nil)
	if err != nil {
		return nil, err
	}
	s.d.setHeaders(req)
	if br != nil {
		if br.Offset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", br.Offset, br.Offset+br.Length-1))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", br.Length-1))
		}
	}
	body, err := s.d.doWithRetry(req)
	if err != nil {
		return nil, err
	}
	defer body.Close()

	data, err := readAllLimited(ctx, body, s.d.limiter)
	if err != nil {
		return nil, err
	}
	if block != nil {
		out, err := aesDecryptInPlace(data, block, computeIV(fixedIV, segIndex))
		if err != nil {
			return nil, err
		}
		data = out
	}
	return data, nil
}

// ParseHexIV 解析 EXT-X-KEY 的 IV 属性（0x 前缀 hex，可 8/16 字节）
func ParseHexIV(s string) ([]byte, error) {
	return parseHexIV(s)
}

// FetchRaw 拉取任意资源（EXT-X-MAP init 段等），不做解密。
func (s *StreamClient) FetchRaw(ctx context.Context, url string) ([]byte, error) {
	body, err := s.d.httpGet(ctx, url)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	return io.ReadAll(body)
}
