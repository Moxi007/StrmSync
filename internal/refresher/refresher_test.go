package refresher

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
)

type mockRefreshClient struct {
	mu      sync.Mutex
	calls   []string
	failMap map[string]int // dir -> remaining failures (negative = always fail)
	onCall  func(dir string) error
}

func (m *mockRefreshClient) RefreshMediaServer(ctx context.Context, req pluginsdk.MediaServerRefreshRequest) (*pluginsdk.MediaServerRefreshResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	m.calls = append(m.calls, req.Path)
	rem := m.failMap[req.Path]
	if rem > 0 {
		m.failMap[req.Path] = rem - 1
	}
	cb := m.onCall
	m.mu.Unlock()

	if cb != nil {
		if err := cb(req.Path); err != nil {
			return nil, err
		}
	}
	if rem != 0 {
		return nil, errors.New("temporary media server error")
	}
	return &pluginsdk.MediaServerRefreshResponse{Success: true}, nil
}

func TestDebouncerRetryAndCancelPreservation(t *testing.T) {
	cli := &mockRefreshClient{
		failMap: map[string]int{
			"/media/a": 1,  // 首次失败，第二次成功
			"/media/b": -1, // 永久失败，达上限后放弃
		},
	}
	d := New(cli, config.MediaRefreshConfig{
		Enabled:      true,
		DebounceSec:  60,
		PathMappings: []config.PathMapping{{From: "/strm", To: "/media"}},
	}, pluginsdk.NewLogger(io.Discard))
	defer d.Close()

	d.Add("/strm/a/m1.strm")
	d.Add("/strm/a/m2.strm") // 同目录收敛去重
	d.Add("/strm/b/m3.strm")
	d.Add("/strm/c/m4.strm")

	if got := d.PendingCount(); got != 3 {
		t.Fatalf("待刷新目录数=%d, want 3", got)
	}

	// 第 1 次 Flush：/media/c 成功，/media/a 与 /media/b 失败回队
	d.Flush(context.Background())
	if got := d.PendingCount(); got != 2 {
		t.Fatalf("第 1 次 Flush 后失败目录应回队，PendingCount=%d, want 2", got)
	}

	// 第 2 次 Flush：/media/a 重试成功，/media/b 第 2 次失败仍保留
	d.Flush(context.Background())
	if got := d.PendingCount(); got != 1 {
		t.Fatalf("第 2 次 Flush 后应仅剩 /media/b，PendingCount=%d, want 1", got)
	}

	// 第 3 次 Flush：/media/b 达到最大重试次数 (3) 后放弃，不再无限积压
	d.Flush(context.Background())
	if got := d.PendingCount(); got != 0 {
		t.Fatalf("达上限后应放弃失败目录，PendingCount=%d, want 0", got)
	}

	// 上下文取消时应保留未处理尾部目录，且不消耗重试额度
	ctx, cancel := context.WithCancel(context.Background())
	cli.mu.Lock()
	cli.failMap = map[string]int{}
	cli.onCall = func(dir string) error {
		if dir == "/media/d1" {
			cancel()
		}
		return nil
	}
	cli.mu.Unlock()

	d.Add("/strm/d1/x.strm")
	d.Add("/strm/d2/x.strm")
	d.Add("/strm/d3/x.strm")
	d.Flush(ctx)
	if got := d.PendingCount(); got != 2 {
		t.Fatalf("取消后未遍历目录 d2/d3 应回队保留，PendingCount=%d, want 2", got)
	}

	cli.mu.Lock()
	cli.onCall = nil
	cli.mu.Unlock()
	d.Flush(context.Background())
	if got := d.PendingCount(); got != 0 {
		t.Fatalf("恢复后补刷应清空队列，PendingCount=%d, want 0", got)
	}
}

func TestDebouncerCloseDrainsPendingDirs(t *testing.T) {
	cli := &mockRefreshClient{failMap: map[string]int{}}
	d := New(cli, config.MediaRefreshConfig{
		Enabled:     true,
		DebounceSec: 60,
	}, pluginsdk.NewLogger(io.Discard))

	d.Add("/strm/Movies/a.strm")
	d.Add("/strm/TV/b.strm")
	// 直接调用 Close() 必须在关闭前排空待刷新目录，不得静默丢弃
	d.Close()

	cli.mu.Lock()
	gotCalls := append([]string(nil), cli.calls...)
	cli.mu.Unlock()
	if len(gotCalls) != 2 || gotCalls[0] != "/strm/Movies" || gotCalls[1] != "/strm/TV" {
		t.Fatalf("Close 应排空全部待刷新目录，实际调用=%v", gotCalls)
	}

	// CloseWithFlush 在失败时返回未处理目录
	cli2 := &mockRefreshClient{failMap: map[string]int{"/strm/Fail": -1}}
	d2 := New(cli2, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60}, pluginsdk.NewLogger(io.Discard))
	d2.Add("/strm/Fail/x.strm")
	d2.Add("/strm/Ok/y.strm")
	rem := d2.CloseWithFlush(context.Background())
	if len(rem) != 1 || rem[0] != "/strm/Fail" {
		t.Fatalf("CloseWithFlush 应返回失败目录 /strm/Fail，实际=%v", rem)
	}
}

func TestDebouncerConcurrentFlush(t *testing.T) {
	cli := &mockRefreshClient{failMap: map[string]int{}}
	var mu sync.Mutex
	active, maxActive := 0, 0
	started := make(chan string, 16)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFn()

	cli.onCall = func(dir string) error {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		started <- dir
		<-release
		mu.Lock()
		active--
		mu.Unlock()
		return nil
	}

	d := New(cli, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60, Concurrency: 3}, pluginsdk.NewLogger(io.Discard))
	defer d.Close()
	for i := range 6 {
		d.Add(fmt.Sprintf("/strm/D%d/a.strm", i))
	}

	done := make(chan struct{})
	go func() {
		d.Flush(context.Background())
		close(done)
	}()

	for range 3 {
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			releaseFn()
			t.Fatal("Concurrency=3 未并发启动 3 个刷新请求")
		}
	}
	releaseFn()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("并发 Flush 未在限时内完成")
	}

	mu.Lock()
	gotMax := maxActive
	mu.Unlock()
	if gotMax != 3 {
		t.Fatalf("最大并发=%d, want 3", gotMax)
	}
	if got := d.PendingCount(); got != 0 {
		t.Fatalf("全部成功后 PendingCount=%d, want 0", got)
	}
}

func TestDebouncerConcurrentFailureAndCancel(t *testing.T) {
	cli := &mockRefreshClient{failMap: map[string]int{"/strm/A": 1}}
	d := New(cli, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60, Concurrency: 3}, pluginsdk.NewLogger(io.Discard))
	defer d.Close()
	d.Add("/strm/A/a.strm")
	d.Add("/strm/B/b.strm")
	d.Add("/strm/C/c.strm")

	d.Flush(context.Background())
	if got := d.PendingCount(); got != 1 {
		t.Fatalf("并发 Flush 后仅失败目录应回队，PendingCount=%d, want 1", got)
	}
	d.Flush(context.Background())
	if got := d.PendingCount(); got != 0 {
		t.Fatalf("重试成功后 PendingCount=%d, want 0", got)
	}

	// 父 ctx 取消：所有目录原样回队且不消耗重试次数
	cli2 := &mockRefreshClient{failMap: map[string]int{}}
	d2 := New(cli2, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60, Concurrency: 3}, pluginsdk.NewLogger(io.Discard))
	t.Cleanup(func() {
		cli2.mu.Lock()
		cli2.failMap = map[string]int{}
		cli2.onCall = nil
		cli2.mu.Unlock()
		d2.Close()
	})
	dirs := []string{"/strm/A", "/strm/B", "/strm/C", "/strm/D"}
	for _, dir := range dirs {
		d2.Add(dir + "/x.strm")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cli2.mu.Lock()
	cli2.onCall = func(string) error {
		cancel()
		return errors.New("request canceled")
	}
	cli2.mu.Unlock()
	d2.Flush(ctx)
	if got := d2.PendingCount(); got != len(dirs) {
		t.Fatalf("父 ctx 取消后应保留全部 %d 个目录，PendingCount=%d", len(dirs), got)
	}

	// 取消不消耗重试额度：再连续失败 2 次仍应全部保留（若已消耗则部分目录会提前放弃）
	cli2.mu.Lock()
	cli2.onCall = nil
	for _, dir := range dirs {
		cli2.failMap[dir] = -1
	}
	cli2.mu.Unlock()
	d2.Flush(context.Background())
	d2.Flush(context.Background())
	if got := d2.PendingCount(); got != len(dirs) {
		t.Fatalf("父取消不应消耗重试次数，连续失败 2 次后 PendingCount=%d, want %d", got, len(dirs))
	}

	cli2.mu.Lock()
	cli2.failMap = map[string]int{}
	cli2.mu.Unlock()
	d2.Flush(context.Background())
	if got := d2.PendingCount(); got != 0 {
		t.Fatalf("恢复后补刷应清空队列，PendingCount=%d, want 0", got)
	}
}

func TestDebouncerGlobalConcurrencyCapAndCloseWaitsInFlight(t *testing.T) {
	cli := &mockRefreshClient{failMap: map[string]int{}}
	var mu sync.Mutex
	active, maxActive := 0, 0
	started := make(chan string, 16)
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseFn := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseFn()

	cli.onCall = func(dir string) error {
		mu.Lock()
		active++
		if active > maxActive {
			maxActive = active
		}
		mu.Unlock()
		started <- dir
		<-release
		mu.Lock()
		active--
		mu.Unlock()
		if dir == "/strm/A1" {
			return errors.New("late fail")
		}
		return nil
	}

	d := New(cli, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60, Concurrency: 2}, pluginsdk.NewLogger(io.Discard))
	d.Add("/strm/A1/1.strm")
	d.Add("/strm/A2/2.strm")

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		d.Flush(context.Background())
	}()
	// 等第一批占满 2 个并发槽位，再并发启动第二批 Flush，验证实例级总并发绝不突破 2
	for range 2 {
		<-started
	}
	d.Add("/strm/B1/1.strm")
	d.Add("/strm/B2/2.strm")
	go func() {
		defer wg.Done()
		d.Flush(context.Background())
	}()
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	peakWhileBlocked := maxActive
	mu.Unlock()
	if peakWhileBlocked > 2 {
		releaseFn()
		t.Fatalf("跨重叠 Flush 突破实例级并发上限 2，实际峰值=%d", peakWhileBlocked)
	}

	// 在途批次尚未结束时调用 CloseWithFlush：必须等待在途完成，且迟到失败不得回队到已关闭实例
	closeDone := make(chan []string, 1)
	go func() {
		closeDone <- d.CloseWithFlush(context.Background())
	}()
	time.Sleep(40 * time.Millisecond)
	releaseFn()
	wg.Wait()

	rem := <-closeDone
	if d.PendingCount() != 0 {
		t.Fatalf("关闭后迟到失败不得回队到 pending，PendingCount=%d", d.PendingCount())
	}
	mu.Lock()
	finalPeak := maxActive
	mu.Unlock()
	if finalPeak > 2 {
		t.Fatalf("全过程并发峰值=%d，超出上限 2", finalPeak)
	}
	// /strm/A1 首次在途失败进入 closedRemaining，CloseWithFlush 重试时因 onCall 对 /strm/A1 仍报错最终返回在 rem 中
	foundA1 := false
	for _, dir := range rem {
		if dir == "/strm/A1" {
			foundA1 = true
		}
	}
	if !foundA1 {
		t.Fatalf("CloseWithFlush 应接管并报告在途迟到失败目录 /strm/A1，实际 rem=%v", rem)
	}

	// M1: CloseWithFlush 超时先于在途请求返回时，仍必须将未确认完成的在途目录原样返回（绝不静默丢失）
	blockCh := make(chan struct{})
	inCall := make(chan struct{}, 1)
	cli2 := &mockRefreshClient{failMap: map[string]int{}}
	cli2.onCall = func(string) error {
		select {
		case inCall <- struct{}{}:
		default:
		}
		<-blockCh
		return errors.New("after timeout")
	}
	d2 := New(cli2, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60, Concurrency: 2}, pluginsdk.NewLogger(io.Discard))
	d2.Add("/strm/Slow/x.strm")
	flushDone := make(chan struct{})
	go func() {
		d2.Flush(context.Background())
		close(flushDone)
	}()
	<-inCall

	shortCtx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	rem2 := d2.CloseWithFlush(shortCtx)
	cancel()
	close(blockCh)
	<-flushDone

	if len(rem2) != 1 || rem2[0] != "/strm/Slow" {
		t.Fatalf("CloseWithFlush 超时后必须返回未确认完成的在途目录 /strm/Slow，实际=%v", rem2)
	}
	// RequeueDirs 可无缝恢复未完成目录
	d3 := New(&mockRefreshClient{failMap: map[string]int{}}, config.MediaRefreshConfig{Enabled: true, DebounceSec: 60}, pluginsdk.NewLogger(io.Discard))
	defer d3.Close()
	d3.RequeueDirs(rem2)
	if got := d3.PendingCount(); got != 1 {
		t.Fatalf("RequeueDirs 恢复后 PendingCount=%d, want 1", got)
	}
}
