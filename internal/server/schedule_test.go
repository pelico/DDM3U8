package server

import (
	"path/filepath"
	"testing"
	"time"
)

func mkRule(t, action string, kb int) ScheduleRule {
	return ScheduleRule{Time: t, Action: action, LimitKB: kb}
}

// TestPickRuleWindow 窗口选择：时间升序取 <= now 的最后一条；早于全部时回绕
func TestPickRuleWindow(t *testing.T) {
	rules := []ScheduleRule{
		mkRule("06:00", SchedActionPause, 0),
		mkRule("01:00", SchedActionFull, 0),
		mkRule("12:30", SchedActionLimit, 50),
	}
	cases := []struct {
		now  string
		want string // 期望命中的规则时间
	}{
		{"00:15", "12:30"}, // 深夜回绕：沿用昨天最后一条
		{"01:00", "01:00"},
		{"05:59", "01:00"},
		{"06:00", "06:00"},
		{"12:29", "06:00"},
		{"12:30", "12:30"},
		{"23:59", "12:30"},
	}
	for _, c := range cases {
		got := pickRule(rules, c.now)
		if got == nil || got.Time != c.want {
			t.Errorf("now=%s: got %v, want %s", c.now, got, c.want)
		}
	}
	if pickRule(nil, "12:00") != nil {
		t.Error("空规则表应返回 nil")
	}
}

// TestScheduleValidation SetSchedule 的入参校验
func TestScheduleValidation(t *testing.T) {
	m, dir := newMediaTestManager(t)
	if err := m.SetSchedule(true, []ScheduleRule{mkRule("1pm", SchedActionFull, 0)}); err == nil {
		t.Error("非法时间格式应报错")
	}
	if err := m.SetSchedule(true, []ScheduleRule{mkRule("01:00", "boom", 0)}); err == nil {
		t.Error("未知动作应报错")
	}
	if err := m.SetSchedule(true, []ScheduleRule{mkRule("01:00", SchedActionLimit, 0)}); err == nil {
		t.Error("限速值为 0 应报错")
	}
	if err := m.SetSchedule(true, []ScheduleRule{mkRule("01:00", SchedActionLimit, 50)}); err != nil {
		t.Errorf("合法规则不应报错: %v", err)
	}
	enabled, rules, _ := m.GetSchedule()
	if !enabled || len(rules) != 1 || rules[0].LimitKB != 50 {
		t.Errorf("GetSchedule 回读不符: enabled=%v rules=%+v", enabled, rules)
	}
	_ = dir
}

// TestSchedulePauseResume 定时暂停→恢复联动：窗口内手动恢复的任务不被自动恢复覆盖语义
func TestSchedulePauseResume(t *testing.T) {
	m, dir := newMediaTestManager(t)
	id1, _ := m.CreateWithDirEx("http://test/sched1.m3u8", "sched1", nil, dir, 3, "", "", false)
	id2, _ := m.CreateWithDirEx("http://test/sched2.m3u8", "sched2", nil, dir, 3, "", "", false)

	// 任务刚创建处于排队中，模拟暂停窗口：pauseAllForSchedule 应暂停两者并记录
	m.pauseAllForSchedule()
	if got := m.tasks[id1].Status; got != StatusPaused {
		t.Errorf("任务1应被定时暂停，实际 %s", got)
	}
	if got := m.tasks[id2].Status; got != StatusPaused {
		t.Errorf("任务2应被定时暂停，实际 %s", got)
	}
	// 用户手动恢复任务2（恢复后异步触发调度，可能很快被拉起为下载中，
	// 断言"已离开暂停态"即可，不与后台调度竞态）
	m.Resume(id2)
	if got := m.tasks[id2].Status; got == StatusPaused {
		t.Fatalf("手动恢复后任务2不应仍是暂停态，实际 %s", got)
	}
	// 窗口结束：只恢复被定时暂停记录的任务（任务1），任务2保持用户的手动状态。
	// 恢复后调度器会异步接管（排队→下载→假URL快速失败均属正常），
	// 断言"已离开暂停态"：若未被恢复，任务1必然仍是暂停态。
	m.resumeAutoPaused()
	if got := m.tasks[id1].Status; got == StatusPaused {
		t.Errorf("窗口结束任务1应被恢复（不再处于暂停态），实际 %s", got)
	}
	// 任务2：手动恢复生效即可。注意其恢复后会异步触发调度（未启用定时则正常拉起），
	// 断言"已离开暂停态"而不是死盯排队中，避免与后台调度产生竞态。
	if got := m.tasks[id2].Status; got == StatusPaused {
		t.Errorf("任务2不应仍是暂停态，实际 %s", got)
	}
}

// TestScheduleRetryFailed 窗口开始重试失败任务：只有失败状态被重新入队
func TestScheduleRetryFailed(t *testing.T) {
	m, dir := newMediaTestManager(t)
	idF, _ := m.CreateWithDirEx("http://test/retry1.m3u8", "retry1", nil, dir, 3, "", "", true)
	idOk, _ := m.CreateWithDirEx("http://test/retry2.m3u8", "retry2", nil, dir, 3, "", "", true)

	// 造状态：idF 失败，idOk 保持已暂停（避免后台调度器竞态把它拉起）
	m.mu.Lock()
	m.tasks[idF].Status = StatusFailed
	m.mu.Unlock()

	m.retryFailedForSchedule(true)
	// 被重试的任务必然离开失败态（排队中，可能已被后台调度拉起为下载中）
	if got := m.tasks[idF].Status; got == StatusFailed {
		t.Errorf("失败任务应被重试入队，实际 %s", got)
	}
	if got := m.tasks[idOk].Status; got != StatusPaused {
		t.Errorf("非失败任务不应受影响，实际 %s", got)
	}
	// want=false 时不动作
	m.mu.Lock()
	m.tasks[idF].Status = StatusFailed
	m.mu.Unlock()
	m.retryFailedForSchedule(false)
	if got := m.tasks[idF].Status; got != StatusFailed {
		t.Errorf("want=false 不应重试，实际 %s", got)
	}
}

// TestSchedulePauseWindowQueued 暂停窗口内新排队任务不被调度启动；
// 用户手动恢复的任务可立即启动；窗口结束后积压的排队任务被补跑
func TestSchedulePauseWindowQueued(t *testing.T) {
	dir := t.TempDir()
	m := NewTaskManager(4, dir, dir, "", "", "") // 4 并发槽，避免槽位竞争干扰断言

	// 构造覆盖全天的暂停窗口（00:00 起的 pause 规则经回绕覆盖任意当前时刻）
	if err := m.SetSchedule(true, []ScheduleRule{mkRule("00:00", SchedActionPause, 0)}); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	// 窗口内新添加的任务：显式触发调度也必须保持排队（不空耗并发槽）
	idHold, _ := m.CreateWithDirEx("http://test/hold.m3u8", "hold", nil, dir, 3, "", "", false)
	m.schedule()
	m.mu.RLock()
	got := m.tasks[idHold].Status
	m.mu.RUnlock()
	if got != StatusQueued {
		t.Fatalf("暂停窗口内新任务应保持排队，实际 %s", got)
	}

	// 手动恢复：用户覆盖优先，应被允许立即启动（离开排队态）。
	// 真实路径：窗口的 pauseAllForSchedule 先把任务暂停，用户再点恢复。
	m.Pause(idHold)
	m.Resume(idHold)
	waitLeaveQueued(t, m, idHold, 2*time.Second, "手动恢复的任务应被启动")

	// 窗口内再添加一个任务：同样保持排队
	idBack, _ := m.CreateWithDirEx("http://test/back.m3u8", "back", nil, dir, 3, "", "", false)
	m.mu.RLock()
	got = m.tasks[idBack].Status
	m.mu.RUnlock()
	if got != StatusQueued {
		t.Fatalf("窗口内第二个新任务也应保持排队，实际 %s", got)
	}

	// 窗口结束（关闭定时）：evalSchedule 补跑积压任务
	if err := m.SetSchedule(false, nil); err != nil {
		t.Fatalf("SetSchedule(false): %v", err)
	}
	waitLeaveQueued(t, m, idBack, 2*time.Second, "窗口结束后积压任务应被补跑启动")
}

// waitLeaveQueued 轮询等待指定任务离开排队态（schedule 占位是同步的，但触发路径多为 goroutine）
func waitLeaveQueued(t *testing.T, m *TaskManager, id string, timeout time.Duration, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		m.mu.RLock()
		st := m.tasks[id].Status
		m.mu.RUnlock()
		if st != StatusQueued {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s（2s 内仍为排队中）", msg)
}

// TestScheduleDedupSameTime 同一时刻多条规则：保存时去重，保留列表中靠后那条（后加覆盖先加）
func TestScheduleDedupSameTime(t *testing.T) {
	m, _ := newMediaTestManager(t)
	rules := []ScheduleRule{
		mkRule("01:00", SchedActionLimit, 100), // 同刻靠前，应被靠后覆盖
		mkRule("02:00", SchedActionFull, 0),
		mkRule("01:00", SchedActionFull, 0), // 靠后，保留
	}
	if err := m.SetSchedule(true, rules); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}
	_, got, _ := m.GetSchedule()
	if len(got) != 2 {
		t.Fatalf("应去重为 2 条规则，实际 %d 条: %+v", len(got), got)
	}
	for _, r := range got {
		if r.Time == "01:00" && r.Action != SchedActionFull {
			t.Errorf("01:00 应保留列表靠后的全速规则，实际 %+v", r)
		}
	}
	// pickRule 对同刻输入也应确定性取靠后者（防御：绕过 SetSchedule 的直接构造）
	pick := pickRule(rules, "01:30")
	if pick == nil || pick.Time != "01:00" || pick.Action != SchedActionFull {
		t.Errorf("pickRule 同刻应取列表靠后者，实际 %+v", pick)
	}
}

// TestSchedulePersist 定时计划随 dbFile 持久化与回读（模拟重启）
func TestSchedulePersist(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "tasks_history.json")
	m := NewTaskManager(1, dir, dir, "", "", dbPath)
	rules := []ScheduleRule{mkRule("01:00", SchedActionFull, 0), mkRule("06:00", SchedActionLimit, 50)}
	if err := m.SetSchedule(true, rules); err != nil {
		t.Fatalf("SetSchedule: %v", err)
	}

	m2 := NewTaskManager(1, dir, dir, "", "", dbPath)
	m2.LoadTasks() // 从同一 dbPath 回读
	enabled, got, _ := m2.GetSchedule()
	if !enabled || len(got) != 2 || got[0].Time != "01:00" || got[1].Action != SchedActionLimit || got[1].LimitKB != 50 {
		t.Errorf("持久化回读不符: enabled=%v rules=%+v", enabled, got)
	}
}
