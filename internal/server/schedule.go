package server

import (
	"fmt"
	"regexp"
	"sort"
	"sync"
	"time"
)

// ============ 全局定时计划（speed schedule） ============
//
// 每天按时间表自动切换全局下载策略：全速 / 限速 / 暂停全部。
// 典型用法：凌晨 1 点全速下载，早上 6 点限速到 50KB/s 或暂停所有任务。
//
// 设计要点：
//   - 规则窗口制：每条规则从其时间起生效，直到下一条规则时间为止（跨天回绕，
//     00:00 到今天第一条规则之间沿用昨天最后一条）。没有规则或未启用时不干预。
//   - 状态切换制：后台 goroutine 每 30s 评估一次"当前应生效的规则"，
//     只有与上次应用状态不同才执行切换动作——窗口内的手动改速/手动恢复
//     不会被下一轮 tick 覆盖。
//   - 不碰用户手动设置的全局限速持久值（m.limitMB）：定时限速直接操作共享
//     限速器，窗口结束回到无规则状态时恢复用户手动设定的限速值。
//   - 定时暂停只暂停 下载中/排队中 的任务并记录，窗口结束后只恢复这批任务
//     （用户在暂停窗口里手动恢复过的任务不会被再次自动暂停，直到下个窗口）。
//   - 暂停窗口内新添加的任务保持排队不启动（手动恢复的除外，用户覆盖优先），
//     窗口结束后由 evalSchedule 触发一次补跑；无任务时该扫描零开销直接返回。
//   - 评估循环固定 30s 一跳，但每跳只做"规则 key 比较"，状态未变化即返回——
//     无网络请求、无磁盘 IO、不起 goroutine，任务全部完成/无任务时空转开销可忽略。
//   - 规则持久化在任务 JSON（dbFile.ScheduleRules / ScheduleEnabled），重启沿用。

// ScheduleRule 单条定时规则
type ScheduleRule struct {
	Time    string `json:"time"`     // "HH:MM"（24 小时制，服务器本地时区）
	Action  string `json:"action"`   // full=全速 | limit=限速 | pause=暂停全部
	LimitKB int    `json:"limit_kb"` // action=limit 时生效（KB/s）
	Retry   bool   `json:"retry"`    // 窗口开始时同时重试全部失败任务（pause 动作忽略此项）
}

// 定时动作常量
const (
	SchedActionFull  = "full"
	SchedActionLimit = "limit"
	SchedActionPause = "pause"
)

// schedTimeRe 校验 HH:MM 格式
var schedTimeRe = regexp.MustCompile(`^([01]\d|2[0-3]):[0-5]\d$`)

// schedOnce 保证调度 goroutine 只启动一次（LoadTasks 可能被多次调用的防御）
var schedOnce sync.Once

// startScheduleLoop 启动定时评估循环（30s 一次）
func (m *TaskManager) startScheduleLoop() {
	schedOnce.Do(func() {
		go func() {
			ticker := time.NewTicker(30 * time.Second)
			defer ticker.Stop()
			for range ticker.C {
				m.evalSchedule()
			}
		}()
	})
}

// currentRule 返回当前时刻应生效的规则（无规则/未启用返回 nil）。
func (m *TaskManager) currentRule() *ScheduleRule {
	m.schedMu.Lock()
	if !m.schedEnabled || len(m.schedRules) == 0 {
		m.schedMu.Unlock()
		return nil
	}
	rules := append([]ScheduleRule(nil), m.schedRules...)
	m.schedMu.Unlock()
	return pickRule(rules, time.Now().Format("15:04"))
}

// pickRule 纯函数：从规则列表中选出 now（"HH:MM"）时刻应生效的规则。
// 规则窗口：每条规则从其时间起生效到下一条规则时间为止；
// now 早于所有规则时回绕到最后一条（昨天的窗口延续到现在）。
// 时间相同的规则：稳定排序后取列表中靠后的那条（后添加的覆盖早添加的）。
func pickRule(rules []ScheduleRule, now string) *ScheduleRule {
	if len(rules) == 0 {
		return nil
	}
	// 稳定排序：保持同时间规则的原始先后，保证"后加的覆盖先加的"是确定性行为
	//（sort.Slice 不稳定，同时间多条时生效哪条会是随机结果）
	sorted := append([]ScheduleRule(nil), rules...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Time < sorted[j].Time })
	var pick *ScheduleRule
	for i := range sorted {
		if sorted[i].Time <= now {
			pick = &sorted[i]
		}
	}
	if pick == nil {
		pick = &sorted[len(sorted)-1] // 跨天回绕
	}
	return pick
}

// ruleKey 生成规则的唯一键（含限速值与重试标记，任一变化都算状态变化）
func ruleKey(r *ScheduleRule) string {
	if r == nil {
		return ""
	}
	return r.Time + "|" + r.Action + "|" + fmt.Sprint(r.LimitKB) + "|" + fmt.Sprint(r.Retry)
}

// evalSchedule 评估并应用当前规则；与上次状态相同则不动。
func (m *TaskManager) evalSchedule() {
	rule := m.currentRule()
	key := ruleKey(rule)

	m.schedMu.Lock()
	if m.schedApplied == key {
		m.schedMu.Unlock()
		return
	}
	m.schedApplied = key
	m.schedMu.Unlock()

	if rule == nil {
		// 无生效规则：恢复用户手动设定的全局限速，恢复被定时暂停的任务
		m.applyScheduleRate(int64(m.RateLimit()) * 1024 * 1024)
		m.resumeAutoPaused()
		go m.schedule() // 补跑暂停窗口期间积压的排队任务（无任务时本轮扫描即返回，零开销）
		return
	}
	switch rule.Action {
	case SchedActionFull:
		m.applyScheduleRate(0) // 0 = 不限速
		m.resumeAutoPaused()
		m.retryFailedForSchedule(rule.Retry)
		go m.schedule()
	case SchedActionLimit:
		kb := rule.LimitKB
		if kb <= 0 {
			kb = 1
		}
		m.applyScheduleRate(int64(kb) * 1024)
		m.resumeAutoPaused()
		m.retryFailedForSchedule(rule.Retry)
		go m.schedule()
	case SchedActionPause:
		m.applyScheduleRate(0)
		m.pauseAllForSchedule()
	}
}

// applyScheduleRate 直接设置共享限速器（字节/秒，0=不限速）。
// 不修改用户手动设置的全局限速持久值 m.limitMB，避免定时切换覆盖手动偏好。
func (m *TaskManager) applyScheduleRate(bytesPerSec int64) {
	m.limitLimiter.SetRate(bytesPerSec)
}

// schedPauseActive 定时暂停窗口是否生效（schedule 据此拦截窗口内新排队任务）
func (m *TaskManager) schedPauseActive() bool {
	r := m.currentRule()
	return r != nil && r.Action == SchedActionPause
}

// pauseAllForSchedule 暂停全部 下载中/排队中 的任务，并记录为"定时暂停"。
// 合并中/转换中不动（ffmpeg 阶段短，中断反而要重来）。
func (m *TaskManager) pauseAllForSchedule() {
	m.mu.RLock()
	ids := make([]string, 0, 8)
	for _, id := range m.order {
		if t, ok := m.tasks[id]; ok && (t.Status == StatusDownload || t.Status == StatusQueued) {
			ids = append(ids, id)
		}
	}
	m.mu.RUnlock()
	for _, id := range ids {
		if m.Pause(id) {
			m.schedMu.Lock()
			m.schedAutoPaused[id] = true
			m.schedMu.Unlock()
		}
	}
}

// resumeAutoPaused 恢复上一窗口被定时暂停的任务。
// 用户手动恢复过的任务 Resume 返回 false，自然跳过；然后清空记录——
// 下个暂停窗口重新收集，保证"手动恢复"在窗口内始终生效。
func (m *TaskManager) resumeAutoPaused() {
	m.schedMu.Lock()
	ids := make([]string, 0, len(m.schedAutoPaused))
	for id := range m.schedAutoPaused {
		ids = append(ids, id)
	}
	m.schedAutoPaused = map[string]bool{}
	m.schedMu.Unlock()
	for _, id := range ids {
		m.Resume(id)
	}
}

// retryFailedForSchedule 窗口开始时重试全部失败任务（want=true 时）。
// 适用场景：全速窗口（如凌晨）自动重跑白天失败的下载。
// 注意：URL 已失效的任务会再次失败，明天窗口会再试——不想要的规则删掉即可。
func (m *TaskManager) retryFailedForSchedule(want bool) {
	if !want {
		return
	}
	m.mu.RLock()
	ids := make([]string, 0, 8)
	for _, id := range m.order {
		if t, ok := m.tasks[id]; ok && t.Status == StatusFailed {
			ids = append(ids, id)
		}
	}
	m.mu.RUnlock()
	for _, id := range ids {
		m.Resume(id) // 失败 → 排队中，由调度器正常分配
	}
}

// SetSchedule 校验并保存定时计划（持久化 + 立即评估一次）。
func (m *TaskManager) SetSchedule(enabled bool, rules []ScheduleRule) error {
	for _, r := range rules {
		if !schedTimeRe.MatchString(r.Time) {
			return fmt.Errorf("时间格式必须为 HH:MM（24 小时制），收到 %q", r.Time)
		}
		switch r.Action {
		case SchedActionFull, SchedActionPause:
		case SchedActionLimit:
			if r.LimitKB < 1 || r.LimitKB > 1024*1024 {
				return fmt.Errorf("限速值必须在 1 ~ 1048576 KB/s 之间")
			}
		default:
			return fmt.Errorf("未知动作 %q（支持 full/limit/pause）", r.Action)
		}
	}
	m.schedMu.Lock()
	m.schedEnabled = enabled
	if rules == nil {
		rules = []ScheduleRule{}
	}
	// 同一时间多条规则去重：保留列表中靠后的那条（后加的覆盖先加的）。
	// 靠前的同刻规则永远不可能生效（同刻靠后者必然覆盖），留着只会造成困惑。
	deduped := make([]ScheduleRule, 0, len(rules))
	for i, r := range rules {
		replaced := false
		for _, later := range rules[i+1:] {
			if later.Time == r.Time {
				replaced = true
				break
			}
		}
		if !replaced {
			deduped = append(deduped, r)
		}
	}
	m.schedRules = deduped
	m.schedApplied = "\x00pending" // 强制下一轮 eval 重新应用
	m.schedMu.Unlock()

	m.saveTasks()
	m.evalSchedule() // 保存立即生效，不用等下一个 tick
	return nil
}

// GetSchedule 返回定时计划（启用状态、规则列表、当前生效键）
func (m *TaskManager) GetSchedule() (bool, []ScheduleRule, string) {
	m.schedMu.Lock()
	defer m.schedMu.Unlock()
	rules := append([]ScheduleRule(nil), m.schedRules...)
	return m.schedEnabled, rules, m.schedApplied
}

// describeRule 把规则转成人类可读的生效描述（前端展示用）
func describeRule(r *ScheduleRule) string {
	if r == nil {
		return ""
	}
	var base string
	switch r.Action {
	case SchedActionFull:
		base = "全速下载"
	case SchedActionLimit:
		base = fmt.Sprintf("限速 %d KB/s", r.LimitKB)
	case SchedActionPause:
		base = "已暂停全部任务"
	default:
		return r.Action
	}
	if r.Retry && r.Action != SchedActionPause {
		base += "，并重试失败任务"
	}
	return base
}
