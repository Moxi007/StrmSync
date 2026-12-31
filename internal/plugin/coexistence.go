package plugin

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/config"
)

const (
	kvKeyLastTransferID     = "last_transfer_id"
	kvKeyPendingRefreshDirs = "pending_refresh_dirs"
	hostDirsCacheTTL        = 15 * time.Second
)

func (p *Plugin) invalidateHostDirsCache() {
	p.hostDirsMu.Lock()
	p.hostDirsCache = nil
	p.hostDirsAt = time.Time{}
	p.hostDirsMu.Unlock()
}

// getCachedHostDirectories 带短 TTL 缓存读取宿主目录映射（仅缓存成功响应，错误永不缓存以守住 fail-closed）。
func (p *Plugin) getCachedHostDirectories(ctx context.Context) ([]pluginsdk.DirectoryMapping, error) {
	host := p.getHost()
	if host == nil {
		return nil, fmt.Errorf("宿主能力桥不可用，无法完成 MoviePilot 原生 STRM 目录冲突校验")
	}
	p.hostDirsMu.RLock()
	if p.hostDirsCache != nil && time.Since(p.hostDirsAt) < hostDirsCacheTTL {
		out := append([]pluginsdk.DirectoryMapping(nil), p.hostDirsCache...)
		p.hostDirsMu.RUnlock()
		return out, nil
	}
	p.hostDirsMu.RUnlock()

	dirs, err := host.ListDirectories(ctx)
	if err != nil {
		return nil, err
	}
	p.hostDirsMu.Lock()
	p.hostDirsCache = append([]pluginsdk.DirectoryMapping(nil), dirs...)
	p.hostDirsAt = time.Now()
	p.hostDirsMu.Unlock()
	return dirs, nil
}

// NativeConflict 描述插件任务输出目录与 MP 原生 STRM 目录的冲突。
type NativeConflict struct {
	TaskID         string `json:"task_id"`
	TaskName       string `json:"task_name"`
	TaskDst        string `json:"task_dst"`
	NativeDirName  string `json:"native_dir_name"`
	NativeStrmPath string `json:"native_strm_path"`
	NativeStorage  string `json:"native_storage"`
}

func isNativeCloudStorage(slug string) bool {
	switch strings.ToLower(strings.TrimSpace(slug)) {
	case "u115", "115", "cloud115", "u139", "139", "cloud139", "139yun":
		return true
	default:
		return false
	}
}

// CheckHostDirConflicts 校验任务输出目录是否与 MoviePilot 原生 115 / 139 的 STRM 目录存在重叠或父子嵌套。
func CheckHostDirConflicts(tasks []config.TaskConfig, hostDirs []pluginsdk.DirectoryMapping) []NativeConflict {
	var conflicts []NativeConflict
	for _, t := range tasks {
		if strings.TrimSpace(t.Dst) == "" {
			continue
		}
		for _, hd := range hostDirs {
			nativeStrm := config.CleanPosixPath(hd.StrmPath)
			if nativeStrm == "" {
				continue
			}
			if config.PathsOverlap(t.Dst, nativeStrm) {
				storage := hd.LibraryStorage
				if storage == "" {
					storage = hd.Storage
				}
				conflicts = append(conflicts, NativeConflict{
					TaskID:         t.ID,
					TaskName:       t.Name,
					TaskDst:        t.Dst,
					NativeDirName:  hd.Name,
					NativeStrmPath: nativeStrm,
					NativeStorage:  storage,
				})
			}
		}
	}
	return conflicts
}

// checkTaskConflictAgainstHost 实时查询宿主目录列表并校核单个任务（写入前绝不复用概览短缓存，严格 fail-closed）。
func (p *Plugin) checkTaskConflictAgainstHost(ctx context.Context, task *config.TaskConfig) error {
	if task == nil {
		return nil
	}
	host := p.getHost()
	if host == nil {
		return fmt.Errorf("无法完成 MoviePilot 原生 STRM 目录冲突校验（宿主能力桥不可用）")
	}
	dirs, err := host.ListDirectories(ctx)
	if err != nil {
		return fmt.Errorf("无法完成 MoviePilot 原生 STRM 目录冲突校验（请确认已授予 storage:read 权限并检查宿主连接）: %w", err)
	}
	conflicts := CheckHostDirConflicts([]config.TaskConfig{*task}, dirs)
	if len(conflicts) > 0 {
		c := conflicts[0]
		return fmt.Errorf(
			"共存冲突拦截：任务 %q 的输出目录 (%s) 与 MoviePilot 原生目录 %q 的 STRM 目录 (%s) 重叠或嵌套，请调整为独立子目录",
			c.TaskName, c.TaskDst, c.NativeDirName, c.NativeStrmPath,
		)
	}
	return nil
}

// handleTransferComplete 处理 MP 整理入库完成事件：跳过原生 u115/u139 与已生成 STRM 的记录，仅对命中的挂载盘任务秒级生成 STRM。
func (p *Plugin) handleTransferComplete(ctx context.Context, payload map[string]any) error {
	p.eventMu.RLock()
	defer p.eventMu.RUnlock()

	cfg := p.getConfig()
	if !cfg.Enabled || !cfg.EventSync.OnTransferComplete {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	var ev pluginsdk.TransferCompleteEventData
	if err := json.Unmarshal(raw, &ev); err != nil {
		return nil
	}

	p.transferMu.Lock()
	defer p.transferMu.Unlock()

	ok := p.processTransferRecord(ctx, cfg, ev.TransferID, ev.DestStorage, ev.DestPath, ev.StrmPath)
	if ok && ev.TransferID > 0 {
		// 仅当游标已初始化且本记录紧接在当前游标之后时推进，避免乱序大 ID 跳过尚未补拉的小 ID。
		p.mu.RLock()
		init := p.cursorInitialized
		cur := p.lastTransferID
		p.mu.RUnlock()
		if init && ev.TransferID == cur+1 {
			p.setTransferCursor(ctx, ev.TransferID, true)
		}
	}
	return nil
}

// processTransferRecord 处理单条整理记录；仅当全部命中任务均成功（或记录确认无需处理）时返回 true。
func (p *Plugin) processTransferRecord(ctx context.Context, cfg config.Config, transferID int64, destStorage, destPath, existingStrm string) bool {
	// 原生 115 / 139 或宿主已写出 STRM 的记录，严格跳过保持和平共存
	if isNativeCloudStorage(destStorage) || strings.TrimSpace(existingStrm) != "" {
		return true
	}
	cleanDest := config.CleanPosixPath(destPath)
	if cleanDest == "" {
		return true
	}

	mgr := p.getManager()
	if mgr == nil {
		return false
	}
	allOK := true
	for i := range cfg.Tasks {
		t := &cfg.Tasks[i]
		if !t.Enabled {
			continue
		}
		if !config.PathSameOrUnder(cleanDest, t.Src) {
			continue
		}
		written, err := mgr.HandleSingleLocalFile(ctx, t, cleanDest)
		if err != nil {
			allOK = false
			p.log.Log("WARN", "整理入库联动生成 STRM 失败", map[string]any{
				"task":        t.Name,
				"transfer_id": transferID,
				"dest":        cleanDest,
				"error":       err.Error(),
			})
		} else if written {
			p.log.Log("INFO", "整理入库联动生成 STRM 成功", map[string]any{
				"task":        t.Name,
				"transfer_id": transferID,
				"dest":        cleanDest,
			})
		}
	}
	return allOK
}

// catchupTransfers 按 last_transfer_id 游标向宿主补拉停机期间遗漏的整理记录（串行防竞态，遇失败停止推进游标以便重试）。
func (p *Plugin) catchupTransfers(ctx context.Context) int {
	p.eventMu.RLock()
	defer p.eventMu.RUnlock()

	cfg := p.getConfig()
	host := p.getHost()
	if !cfg.Enabled || !cfg.EventSync.OnTransferComplete || host == nil {
		return 0
	}

	p.transferMu.Lock()
	defer p.transferMu.Unlock()

	p.mu.RLock()
	sinceID := p.lastTransferID
	initialized := p.cursorInitialized
	p.mu.RUnlock()

	// 首次初始化且无历史游标时，直接锚定到整理历史尾部最新 ID，避免把旧历史全量重放。
	if !initialized {
		latestID, err := p.anchorLatestTransferID(ctx, host)
		if err != nil {
			p.log.Log("DEBUG", "初始化锚定整理历史尾部游标失败，稍后重试", map[string]any{"error": err.Error()})
			return 0
		}
		p.setTransferCursor(ctx, latestID, true)
		return 0
	}

	page, err := host.ListTransferHistorySince(ctx, sinceID, 50)
	if err != nil {
		p.log.Log("DEBUG", "游标补拉整理历史跳过", map[string]any{"since_id": sinceID, "error": err.Error()})
		return 0
	}
	if page == nil || len(page.Items) == 0 {
		return 0
	}

	count := 0
	var highestContiguousID int64
	hasContiguousAdvance := false
	for _, item := range page.Items {
		if ctx.Err() != nil {
			break
		}
		if !item.Status {
			if item.ID > highestContiguousID {
				highestContiguousID = item.ID
				hasContiguousAdvance = true
			}
			continue
		}
		if !p.processTransferRecord(ctx, cfg, item.ID, item.DestStorage, item.DestPath, item.StrmPath) {
			// 本条处理失败：立即停止推进游标，确保下轮补拉从本条重试。
			p.log.Log("WARN", "游标补拉遇到处理失败记录，暂停推进游标等待下次重试", map[string]any{
				"transfer_id": item.ID,
				"dest":        item.DestPath,
			})
			break
		}
		if item.ID > highestContiguousID {
			highestContiguousID = item.ID
			hasContiguousAdvance = true
		}
		count++
	}
	// 仅在连续成功前缀结束时写一次 KVSet（KVSet 失败不视为持久化完成）
	if hasContiguousAdvance {
		p.setTransferCursor(ctx, highestContiguousID, true)
	}
	return count
}

// anchorLatestTransferID 获取宿主整理历史的尾部最大 ID：优先使用按 ID 倒序的分页接口 O(1) 读取，不支持时分页扫至尾部。
func (p *Plugin) anchorLatestTransferID(ctx context.Context, host *pluginsdk.HostClient) (int64, error) {
	page, err := host.ListTransferHistory(ctx, pluginsdk.ListTransferHistoryRequest{
		Page:  1,
		Count: 1,
	})
	if err == nil && page != nil {
		if len(page.Items) > 0 {
			return page.Items[0].ID, nil
		}
		return 0, nil
	}

	// 兼容旧版宿主（不支持过滤分页时，按升序游标快速翻到最后一页）
	var cursor int64
	const maxPages = 200
	for range maxPages {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		p2, sErr := host.ListTransferHistorySince(ctx, cursor, 500)
		if sErr != nil {
			return 0, sErr
		}
		if p2 == nil || len(p2.Items) == 0 {
			return cursor, nil
		}
		var pageMax int64
		for _, it := range p2.Items {
			if it.ID > pageMax {
				pageMax = it.ID
			}
		}
		if pageMax <= cursor {
			return cursor, nil
		}
		cursor = pageMax
		if !p2.HasMore {
			return cursor, nil
		}
	}
	return 0, fmt.Errorf("历史整理记录超过分页锚定上限，已放弃回退锚定")
}

func (p *Plugin) setTransferCursor(ctx context.Context, transferID int64, markInit bool) {
	if transferID < 0 {
		return
	}
	p.mu.RLock()
	curInit := p.cursorInitialized
	curID := p.lastTransferID
	host := p.host
	p.mu.RUnlock()

	nextInit := curInit || markInit
	nextID := curID
	if transferID > nextID {
		nextID = transferID
	}
	if nextInit == curInit && nextID == curID {
		return
	}
	if host != nil {
		if err := host.KVSet(ctx, kvKeyLastTransferID, nextID); err != nil {
			p.log.Log("WARN", "持久化整理游标 KVSet 失败，保留旧游标待重试", map[string]any{
				"transfer_id": nextID,
				"error":       err.Error(),
			})
			return
		}
	}
	p.mu.Lock()
	if nextInit {
		p.cursorInitialized = true
	}
	if nextID > p.lastTransferID {
		p.lastTransferID = nextID
	}
	p.mu.Unlock()
}

// handleMediaScraped 响应 MP 刮削完成事件，对路径命中的已启用任务（含本地挂载可达的 GDrive 任务）同步新增伴生元数据。
func (p *Plugin) handleMediaScraped(ctx context.Context, payload map[string]any) error {
	p.eventMu.RLock()
	defer p.eventMu.RUnlock()

	cfg := p.getConfig()
	if !cfg.Enabled || !cfg.EventSync.OnMediaScraped {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	var ev pluginsdk.MediaScrapedEventData
	if err := json.Unmarshal(raw, &ev); err != nil {
		return nil
	}
	cleanTarget := config.CleanPosixPath(ev.TargetPath)
	if cleanTarget == "" {
		return nil
	}
	mgr := p.getManager()
	if mgr == nil {
		return nil
	}
	for i := range cfg.Tasks {
		t := &cfg.Tasks[i]
		if !t.Enabled || !t.HasCompanionSync() {
			continue
		}
		if !config.PathSameOrUnder(cleanTarget, t.Src) {
			continue
		}
		if synced, err := mgr.HandleMediaScraped(ctx, t, cleanTarget); err == nil && synced > 0 {
			p.log.Log("INFO", "刮削联动同步伴生元数据完成", map[string]any{
				"task":   t.Name,
				"target": cleanTarget,
				"synced": synced,
			})
		}
	}
	return nil
}

// handleFileDeleted 响应 MP 整理记录/文件删除事件，同步清理路径命中任务（含 GDrive 挂载任务）的 .strm。
func (p *Plugin) handleFileDeleted(ctx context.Context, payload map[string]any) error {
	p.eventMu.RLock()
	defer p.eventMu.RUnlock()

	cfg := p.getConfig()
	if !cfg.Enabled || !cfg.EventSync.OnFileDeleted {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil
	}
	var ev pluginsdk.DownloadFileDeletedEventData
	if err := json.Unmarshal(raw, &ev); err != nil {
		return nil
	}
	if isNativeCloudStorage(ev.Storage) {
		return nil
	}
	mgr := p.getManager()
	if mgr == nil {
		return nil
	}
	candidates := []string{ev.Dest, ev.FilePath, ev.Src}
	seen := make(map[string]bool)
	for _, rawPath := range candidates {
		cp := config.CleanPosixPath(rawPath)
		if cp == "" || seen[cp] {
			continue
		}
		seen[cp] = true
		for i := range cfg.Tasks {
			t := &cfg.Tasks[i]
			if !t.Enabled {
				continue
			}
			if !config.PathSameOrUnder(cp, t.Src) {
				continue
			}
			if deleted, err := mgr.HandleFileDeleted(ctx, t, cp); err != nil {
				p.log.Log("WARN", "删除联动清理 STRM 失败", map[string]any{"task": t.Name, "path": cp, "error": err.Error()})
			} else if deleted {
				p.log.Log("INFO", "删除联动清理 STRM 完成", map[string]any{"task": t.Name, "path": cp})
			}
		}
	}
	return nil
}
