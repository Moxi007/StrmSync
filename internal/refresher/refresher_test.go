package refresher

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"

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
