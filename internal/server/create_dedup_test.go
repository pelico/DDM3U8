package server

import "testing"

// 同 URL 已有活跃任务时应复用而非新建（对齐 Python 版"链接已存在活跃任务则跳过"）
func TestCreateURLActiveDedup(t *testing.T) {
	m, dir := newMediaTestManager(t)

	id1, created := m.CreateWithDirEx("http://x/a.m3u8", "n1", nil, dir, 3, "", "", false)
	if !created {
		t.Fatal("首次创建应返回 created=true")
	}

	// 同 URL 再创建：应复用活跃任务（排队中）
	id2, created := m.CreateWithDirEx("http://x/a.m3u8", "n2", nil, dir, 3, "", "", false)
	if created || id2 != id1 {
		t.Fatalf("活跃同 URL 应复用: got id=%s created=%v want id=%s created=false", id2, created, id1)
	}

	// 已暂停的任务也算活跃，同样去重
	m.mu.Lock()
	m.tasks[id1].Status = StatusPaused
	m.mu.Unlock()
	id3, created := m.CreateWithDirEx("http://x/a.m3u8", "n3", nil, dir, 3, "", "", false)
	if created || id3 != id1 {
		t.Fatalf("暂停的同 URL 也应复用: got id=%s created=%v", id3, created)
	}

	// 失败/完成/取消不算活跃：允许重新创建（重试语义）
	for _, st := range []string{StatusFailed, StatusDone, StatusCanceled} {
		m.mu.Lock()
		m.tasks[id1].Status = st
		m.mu.Unlock()
		id4, created := m.CreateWithDirEx("http://x/a.m3u8", "n4", nil, dir, 3, "", "", false)
		if !created || id4 == id1 {
			t.Fatalf("状态=%s 应允许新建: got id=%s created=%v", st, id4, created)
		}
		// 清掉新建的，避免影响下一轮
		m.mu.Lock()
		delete(m.tasks, id4)
		for i, oid := range m.order {
			if oid == id4 {
				m.order = append(m.order[:i], m.order[i+1:]...)
				break
			}
		}
		m.mu.Unlock()
	}

	// 不同 URL 不受影响
	id5, created := m.CreateWithDirEx("http://x/b.m3u8", "n5", nil, dir, 3, "", "", false)
	if !created || id5 == id1 {
		t.Fatalf("不同 URL 应正常新建: got id=%s created=%v", id5, created)
	}
}

// 幂等键去重不受 URL 去重影响，两者独立生效
func TestCreateIdemKeyStillWorks(t *testing.T) {
	m, dir := newMediaTestManager(t)
	id1, created := m.CreateWithDirEx("http://x/a.m3u8", "n1", nil, dir, 3, "", "key1", false)
	if !created {
		t.Fatal("首次创建应成功")
	}
	id2, created := m.CreateWithDirEx("http://x/a.m3u8", "n2", nil, dir, 3, "", "key1", false)
	if created || id2 != id1 {
		t.Fatalf("同 idemKey 应复用: got id=%s created=%v", id2, created)
	}
	// 不同 key、不同 URL → 新建
	id3, created := m.CreateWithDirEx("http://x/c.m3u8", "n3", nil, dir, 3, "", "key2", false)
	if !created || id3 == id1 {
		t.Fatalf("不同 key/url 应新建: got id=%s created=%v", id3, created)
	}
}
