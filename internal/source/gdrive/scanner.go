package gdrive

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
	"github.com/Moxi007/StrmSync/internal/source"
	"github.com/Moxi007/StrmSync/internal/store"
	"golang.org/x/sync/errgroup"
)

type driveFile struct {
	ID           string   `json:"id"`
	Name         string   `json:"name"`
	MimeType     string   `json:"mimeType"`
	Parents      []string `json:"parents"`
	Size         string   `json:"size"`
	ModifiedTime string   `json:"modifiedTime"`
	Trashed      bool     `json:"trashed"`
}

type filesListResponse struct {
	NextPageToken string      `json:"nextPageToken"`
	Files         []driveFile `json:"files"`
}

type changeItem struct {
	FileID     string     `json:"fileId"`
	Removed    bool       `json:"removed"`
	ChangeType string     `json:"changeType"`
	File       *driveFile `json:"file"`
}

type changesListResponse struct {
	NextPageToken     string       `json:"nextPageToken"`
	NewStartPageToken string       `json:"newStartPageToken"`
	Changes           []changeItem `json:"changes"`
}

type emitFailure struct {
	err error
}

func (e *emitFailure) Error() string { return e.err.Error() }
func (e *emitFailure) Unwrap() error { return e.err }

type folderNode struct {
	id  string
	rel string
}

// Scan 扫描 Google Drive 任务源目录：全量并发 BFS 或 Changes API 增量，严格流式 emit。
func (p *Provider) Scan(ctx context.Context, task *config.TaskConfig, emit func(source.Entry) error) (source.ScanSummary, error) {
	summary := source.ScanSummary{}
	if task == nil {
		return summary, errors.New("gdrive: 任务配置为空")
	}
	if emit == nil {
		return summary, errors.New("gdrive: emit 回调不能为空")
	}

	cfg := p.configSnapshot()
	resolved, err := p.resolveTaskRoot(ctx, task, cfg)
	if err != nil {
		return summary, err
	}
	summary.DriveID = resolved.DriveID
	summary.FolderID = resolved.FolderID

	mode := strings.ToLower(strings.TrimSpace(task.GDriveScanMode))
	var state *store.GDriveState
	if p.store != nil {
		state, err = p.store.GetGDriveState(ctx, task.ID)
		if err != nil {
			return summary, fmt.Errorf("读取 GDrive 增量状态失败: %w", err)
		}
	}
	validState := state != nil &&
		strings.TrimSpace(state.ChangeToken) != "" &&
		state.DriveID == resolved.DriveID &&
		state.FolderID == resolved.FolderID

	useIncremental := validState && (mode == "" || mode == config.GDriveScanModeAuto || mode == config.GDriveScanModeIncremental)
	if useIncremental {
		incrSummary, incrErr := p.scanIncremental(ctx, task, resolved, state.ChangeToken, emit)
		if incrErr == nil {
			return incrSummary, nil
		}
		if isInvalidChangeTokenErr(incrErr) {
			if p.log != nil {
				p.log.Log("WARN", "GDrive ChangeToken 已失效，自动回退执行全量扫描", map[string]any{
					"task":  task.Name,
					"error": incrErr.Error(),
				})
			}
			return p.scanFull(ctx, task, resolved, emit)
		}
		return incrSummary, incrErr
	}
	return p.scanFull(ctx, task, resolved, emit)
}

func (p *Provider) resolveTaskRoot(ctx context.Context, task *config.TaskConfig, cfg Config) (*ResolveResult, error) {
	src := config.CleanPosixPath(task.Src)
	bestIdx := -1
	bestLen := -1
	for i, rm := range cfg.RootMappings {
		local := config.CleanPosixPath(rm.LocalPath)
		if local == "" {
			continue
		}
		if config.PathSameOrUnder(src, local) && len(local) > bestLen {
			bestLen = len(local)
			bestIdx = i
		}
	}
	if bestIdx < 0 {
		return nil, fmt.Errorf("任务 %q 的源路径 %s 未匹配任何 GDrive 根映射", task.Name, src)
	}
	rm := cfg.RootMappings[bestIdx]
	local := config.CleanPosixPath(rm.LocalPath)
	folderPath := config.CleanPosixPath(rm.FolderPath)
	if folderPath == "" {
		folderPath = "/"
	}
	if src != local {
		sub := strings.TrimPrefix(src, local+"/")
		if sub != "" {
			if folderPath == "/" {
				folderPath = "/" + sub
			} else {
				folderPath = folderPath + "/" + sub
			}
			folderPath = config.CleanPosixPath(folderPath)
		}
	}
	return p.ResolveFolder(ctx, rm.DriveName, folderPath)
}

func (p *Provider) scanFull(ctx context.Context, task *config.TaskConfig, res *ResolveResult, emit func(source.Entry) error) (source.ScanSummary, error) {
	cfg := p.configSnapshot()
	summary := source.ScanSummary{
		FullScan: true,
		ScanMode: "full",
		DriveID:  res.DriveID,
		FolderID: res.FolderID,
	}
	startToken, err := p.getStartPageToken(ctx, res.DriveID)
	if err != nil {
		return summary, fmt.Errorf("获取 GDrive 起始 ChangeToken 失败: %w", err)
	}
	summary.NextChangeToken = startToken

	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.MetadataExtensions, config.DefaultMetadataExtensions)

	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = 1
	}
	if workers > config.MaxGDriveWorkers {
		workers = config.MaxGDriveWorkers
	}

	visited := map[string]bool{res.FolderID: true}
	discoveredFolders := make(map[string]string)
	current := []folderNode{{id: res.FolderID}}
	var emitMu sync.Mutex
	var scanned atomic.Int64
	var listErrors atomic.Int64

	finalize := func() {
		summary.ScannedEntries = scanned.Load()
		summary.ListErrors = listErrors.Load()
	}

	for len(current) > 0 {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		var nextMu sync.Mutex
		var next []folderNode
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(workers)

		for _, node := range current {
			node := node
			g.Go(func() error {
				children, listErr := p.listFolderChildren(gctx, res.DriveID, node, task, func(f driveFile) error {
					entry, ok := buildDriveEntry(task, f, node.rel, videoExts, metaExts)
					if !ok {
						return nil
					}
					emitMu.Lock()
					defer emitMu.Unlock()
					if err := emit(entry); err != nil {
						return &emitFailure{err: err}
					}
					scanned.Add(1)
					return nil
				})
				if listErr != nil {
					var ef *emitFailure
					if errors.As(listErr, &ef) {
						return ef
					}
					if gctx.Err() != nil {
						return gctx.Err()
					}
					listErrors.Add(1)
					if p.log != nil {
						p.log.Log("WARN", "GDrive 文件夹列举失败，已跳过该文件夹", map[string]any{
							"task":      task.Name,
							"folder_id": node.id,
							"error":     listErr.Error(),
						})
					}
					return nil
				}
				nextMu.Lock()
				for _, ch := range children {
					if !visited[ch.id] {
						visited[ch.id] = true
						if ch.rel != "" {
							discoveredFolders[ch.id] = ch.rel
						}
						next = append(next, ch)
					}
				}
				nextMu.Unlock()
				return nil
			})
		}

		if err := g.Wait(); err != nil {
			finalize()
			var ef *emitFailure
			if errors.As(err, &ef) {
				return summary, ef.err
			}
			return summary, err
		}
		current = next
	}

	finalize()
	if p.store != nil && !source.IsDryRun(ctx) {
		var fErr error
		if summary.ListErrors == 0 {
			fErr = p.store.ReplaceGDriveFolders(ctx, task.ID, discoveredFolders)
		} else {
			fErr = p.store.UpsertGDriveFolders(ctx, task.ID, discoveredFolders)
		}
		if fErr != nil {
			listErrors.Add(1)
			finalize()
			if p.log != nil {
				p.log.Log("WARN", "持久化 GDrive 文件夹映射失败，本轮将中止推进游标", map[string]any{
					"task":  task.Name,
					"error": fErr.Error(),
				})
			}
			return summary, fmt.Errorf("持久化 GDrive 文件夹映射失败: %w", fErr)
		}
	}
	return summary, nil
}

func (p *Provider) listFolderChildren(
	ctx context.Context,
	driveID string,
	node folderNode,
	task *config.TaskConfig,
	visitFile func(driveFile) error,
) ([]folderNode, error) {
	var children []folderNode
	pageToken := ""
	for {
		if err := ctx.Err(); err != nil {
			return children, err
		}
		params := url.Values{
			"q":                         {fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQuery(node.id))},
			"fields":                    {"nextPageToken,files(id,name,mimeType,size,modifiedTime,parents)"},
			"pageSize":                  {"1000"},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
		}
		if driveID != "" {
			params.Set("corpora", "drive")
			params.Set("driveId", driveID)
		}
		if pageToken != "" {
			params.Set("pageToken", pageToken)
		}
		var resp filesListResponse
		if err := p.apiGetJSON(ctx, "/files", params, &resp); err != nil {
			return children, err
		}
		for _, f := range resp.Files {
			if !isSafeDriveName(f.Name) {
				continue
			}
			if f.MimeType == folderMimeType {
				childRel := joinRelPath(node.rel, f.Name)
				if shouldSkipDir(childRel, task.ExcludeKeywords) {
					continue
				}
				if strings.TrimSpace(f.ID) != "" {
					children = append(children, folderNode{id: f.ID, rel: childRel})
				}
				continue
			}
			if err := visitFile(f); err != nil {
				return children, err
			}
		}
		if strings.TrimSpace(resp.NextPageToken) == "" {
			break
		}
		pageToken = resp.NextPageToken
	}
	return children, nil
}

type folderMeta struct {
	id      string
	name    string
	parents []string
}

type changeWalker struct {
	p       *Provider
	rootID  string
	folders map[string]folderMeta
}

func (w *changeWalker) cacheFolder(f driveFile) {
	if strings.TrimSpace(f.ID) == "" {
		return
	}
	w.folders[f.ID] = folderMeta{
		id:      f.ID,
		name:    f.Name,
		parents: append([]string(nil), f.Parents...),
	}
}

func (w *changeWalker) getFolder(ctx context.Context, folderID string) (folderMeta, bool, error) {
	if meta, ok := w.folders[folderID]; ok {
		return meta, true, nil
	}
	params := url.Values{
		"fields":            {"id,name,mimeType,parents"},
		"supportsAllDrives": {"true"},
	}
	var f driveFile
	if err := w.p.apiGetJSON(ctx, "/files/"+url.PathEscape(folderID), params, &f); err != nil {
		var ae *apiError
		if errors.As(err, &ae) && (ae.StatusCode == 403 || ae.StatusCode == 404) {
			return folderMeta{}, false, nil
		}
		return folderMeta{}, false, err
	}
	if strings.TrimSpace(f.ID) == "" {
		f.ID = folderID
	}
	meta := folderMeta{
		id:      f.ID,
		name:    f.Name,
		parents: append([]string(nil), f.Parents...),
	}
	w.folders[folderID] = meta
	return meta, true, nil
}

// resolveInSubtree 向上解析父链，判断节点是否位于监控根 folderID 子树下，并返回相对目录路径。
func (w *changeWalker) resolveInSubtree(ctx context.Context, f driveFile, isFolder bool) (bool, string, error) {
	if isFolder && f.ID == w.rootID {
		return true, "", nil
	}
	if len(f.Parents) == 0 {
		return false, "", nil
	}
	current := f.Parents[0]
	visited := make(map[string]bool)
	var names []string
	for range 128 {
		if current == "" {
			return false, "", nil
		}
		if current == w.rootID {
			for i, j := 0, len(names)-1; i < j; i, j = i+1, j-1 {
				names[i], names[j] = names[j], names[i]
			}
			return true, strings.Join(names, "/"), nil
		}
		if visited[current] {
			return false, "", nil
		}
		visited[current] = true
		meta, ok, err := w.getFolder(ctx, current)
		if err != nil {
			return false, "", err
		}
		if !ok {
			return false, "", nil
		}
		names = append(names, meta.name)
		if len(meta.parents) == 0 {
			return false, "", nil
		}
		current = meta.parents[0]
	}
	return false, "", nil
}

type folderSubtreeDelete struct {
	folderID  string
	relPrefix string
}

type activeFolderChange struct {
	file   driveFile
	newRel string
}

func (p *Provider) scanIncremental(
	ctx context.Context,
	task *config.TaskConfig,
	res *ResolveResult,
	initialToken string,
	emit func(source.Entry) error,
) (source.ScanSummary, error) {
	summary := source.ScanSummary{
		FullScan: false,
		ScanMode: "incremental",
		DriveID:  res.DriveID,
		FolderID: res.FolderID,
	}
	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.MetadataExtensions, config.DefaultMetadataExtensions)
	walker := &changeWalker{
		p:       p,
		rootID:  res.FolderID,
		folders: make(map[string]folderMeta),
	}

	pageToken := initialToken
	nextToken := ""
	var scanned int64
	var listErrors int64

	finalize := func() {
		summary.ScannedEntries = scanned
		summary.ListErrors = listErrors
		summary.NextChangeToken = nextToken
	}

	// 1. 拉取全部变更页并按 fileID 合并，同一文件/文件夹在本窗口内仅保留最终态。
	latestByID := make(map[string]changeItem)
	var idOrder []string
	for {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		params := url.Values{
			"pageToken":                 {pageToken},
			"pageSize":                  {"1000"},
			"fields":                    {"nextPageToken,newStartPageToken,changes(fileId,removed,changeType,file(id,name,mimeType,parents,size,modifiedTime,trashed))"},
			"includeRemoved":            {"true"},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
		}
		if res.DriveID != "" {
			params.Set("driveId", res.DriveID)
		}
		var resp changesListResponse
		if err := p.apiGetJSON(ctx, "/changes", params, &resp); err != nil {
			finalize()
			return summary, err
		}
		for _, ch := range resp.Changes {
			fid := changeFileID(ch)
			if fid == "" {
				continue
			}
			if _, seen := latestByID[fid]; !seen {
				idOrder = append(idOrder, fid)
			}
			latestByID[fid] = ch
		}
		if strings.TrimSpace(resp.NextPageToken) != "" {
			pageToken = resp.NextPageToken
			nextToken = resp.NextPageToken
			continue
		}
		if strings.TrimSpace(resp.NewStartPageToken) != "" {
			nextToken = resp.NewStartPageToken
		} else if nextToken == "" {
			nextToken = pageToken
		}
		break
	}

	// 2. 预先将本窗口所有有效文件夹最终态写入 walker 缓存，避免解析父链时多发 files.get 或命中旧父链。
	for _, fid := range idOrder {
		ch := latestByID[fid]
		if !ch.Removed && ch.File != nil && !ch.File.Trashed && ch.File.MimeType == folderMimeType && isSafeDriveName(ch.File.Name) {
			walker.cacheFolder(*ch.File)
		}
	}

	pendingDeletes := make(map[string]source.Entry)
	pendingUpserts := make(map[string]source.Entry)
	var upsertOrder []string
	var folderDeletes []folderSubtreeDelete
	folderUpserts := make(map[string]string)

	recordDelete := func(srcPath, fileID string) {
		if srcPath == "" {
			return
		}
		pendingDeletes[srcPath] = source.Entry{
			Kind:    source.KindDelete,
			SrcPath: srcPath,
			FileID:  fileID,
		}
	}
	recordUpsert := func(e source.Entry) {
		if _, exists := pendingUpserts[e.SrcPath]; !exists {
			upsertOrder = append(upsertOrder, e.SrcPath)
		}
		pendingUpserts[e.SrcPath] = e
	}
	recordWarn := func(fileID string, err error) {
		listErrors++
		if p.log != nil {
			p.log.Log("WARN", "处理 GDrive 增量变更失败，已跳过（本轮不会推进游标）", map[string]any{
				"task":    task.Name,
				"file_id": fileID,
				"error":   err.Error(),
			})
		}
	}

	var activeFolders []activeFolderChange
	var fileIDs []string

	// 3. 分类：先处理文件夹删除/移出/排除，收集子树内有效文件夹变化；非文件夹留待下一阶段处理。
	for _, fid := range idOrder {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		ch := latestByID[fid]
		if ch.Removed || ch.File == nil || ch.File.Trashed {
			// 被永久删除时 ch.File 可能为 nil，因此先查 gdrive_folders 判断是否是已追踪文件夹。
			if p.store != nil {
				oldRel, isTrackedFolder, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
				if err != nil {
					recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
					continue
				}
				if isTrackedFolder && oldRel != "" {
					if err := p.collectFolderPrefixDeletes(ctx, task, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
					continue
				}
			}
			if ch.File != nil && ch.File.MimeType == folderMimeType {
				continue
			}
			fileIDs = append(fileIDs, fid)
			continue
		}

		f := *ch.File
		if !isSafeDriveName(f.Name) {
			continue
		}
		if f.MimeType != folderMimeType {
			fileIDs = append(fileIDs, fid)
			continue
		}

		inSubtree, relDir, err := walker.resolveInSubtree(ctx, f, true)
		if err != nil {
			if ctx.Err() != nil {
				finalize()
				return summary, ctx.Err()
			}
			recordWarn(fid, err)
			continue
		}
		if !inSubtree {
			if p.store != nil {
				oldRel, found, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
				if err != nil {
					recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
					continue
				}
				if found && oldRel != "" {
					if err := p.collectFolderPrefixDeletes(ctx, task, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
				}
			}
			continue
		}
		if f.ID == res.FolderID {
			continue
		}
		newRel := joinRelPath(relDir, f.Name)
		if shouldSkipDir(newRel, task.ExcludeKeywords) {
			if p.store != nil {
				oldRel, found, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
				if err != nil {
					recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
					continue
				}
				if found && oldRel != "" {
					if err := p.collectFolderPrefixDeletes(ctx, task, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
				}
			}
			continue
		}
		activeFolders = append(activeFolders, activeFolderChange{file: f, newRel: newRel})
	}

	// 4. 按路径由浅到深同步改名或移入监控根目录的文件夹子树。
	sort.Slice(activeFolders, func(i, j int) bool {
		di := strings.Count(activeFolders[i].newRel, "/")
		dj := strings.Count(activeFolders[j].newRel, "/")
		if di != dj {
			return di < dj
		}
		return activeFolders[i].newRel < activeFolders[j].newRel
	})
	enumeratedFolders := make(map[string]bool)
	for _, af := range activeFolders {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		var oldRel string
		var found bool
		if p.store != nil {
			var err error
			oldRel, found, err = p.store.GetGDriveFolder(ctx, task.ID, af.file.ID)
			if err != nil {
				recordWarn(af.file.ID, fmt.Errorf("查询文件夹索引失败: %w", err))
				continue
			}
		}
		if found && oldRel == af.newRel {
			folderUpserts[af.file.ID] = af.newRel
			continue
		}
		if found && oldRel != "" && oldRel != af.newRel {
			if err := p.collectFolderPrefixDeletes(ctx, task, oldRel, recordDelete); err != nil {
				recordWarn(af.file.ID, err)
				continue
			}
			folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: af.file.ID, relPrefix: oldRel})
		}
		folderUpserts[af.file.ID] = af.newRel
		if enumeratedFolders[af.file.ID] {
			continue
		}
		subEntries, subFolders, subErr := p.enumerateSubtree(ctx, res.DriveID, folderNode{id: af.file.ID, rel: af.newRel}, task, videoExts, metaExts, enumeratedFolders)
		if subErr != nil {
			if ctx.Err() != nil {
				finalize()
				return summary, ctx.Err()
			}
			recordWarn(af.file.ID, fmt.Errorf("枚举变更文件夹子树失败: %w", subErr))
			continue
		}
		for subID, subRel := range subFolders {
			folderUpserts[subID] = subRel
		}
		for _, entry := range subEntries {
			recordUpsert(entry)
		}
	}

	// 5. 处理所有文件级最终变更。
	for _, fid := range fileIDs {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		ch := latestByID[fid]
		if err := p.collectFileChange(ctx, task, walker, ch, videoExts, metaExts, recordDelete, recordUpsert); err != nil {
			if ctx.Err() != nil {
				finalize()
				return summary, ctx.Err()
			}
			recordWarn(fid, err)
		}
	}

	// 6. 严格按“先全部删除、后全部更新”顺序发给核心引擎，杜绝同路径/同 FileID 乱序竞争。
	delPaths := make([]string, 0, len(pendingDeletes))
	for pth := range pendingDeletes {
		delPaths = append(delPaths, pth)
	}
	sort.Strings(delPaths)
	for _, pth := range delPaths {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		if err := emit(pendingDeletes[pth]); err != nil {
			finalize()
			return summary, err
		}
		scanned++
	}
	for _, pth := range upsertOrder {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		if err := emit(pendingUpserts[pth]); err != nil {
			finalize()
			return summary, err
		}
		scanned++
	}

	// 7. 仅当全部变更均无列举与 emit 错误且非演练时持久化文件夹映射更新。
	if p.store != nil && !source.IsDryRun(ctx) && listErrors == 0 {
		for _, fd := range folderDeletes {
			if err := p.store.DeleteGDriveFolderSubtree(ctx, task.ID, fd.folderID, fd.relPrefix); err != nil {
				recordWarn(fd.folderID, fmt.Errorf("删除文件夹子树映射失败: %w", err))
			}
		}
		if len(folderUpserts) > 0 {
			if err := p.store.UpsertGDriveFolders(ctx, task.ID, folderUpserts); err != nil {
				recordWarn(res.FolderID, fmt.Errorf("更新文件夹映射失败: %w", err))
			}
		}
	}

	finalize()
	return summary, nil
}

func changeFileID(ch changeItem) string {
	fid := strings.TrimSpace(ch.FileID)
	if ch.File != nil && strings.TrimSpace(ch.File.ID) != "" {
		fid = strings.TrimSpace(ch.File.ID)
	}
	return fid
}

func (p *Provider) collectFolderPrefixDeletes(
	ctx context.Context,
	task *config.TaskConfig,
	oldRel string,
	recordDelete func(srcPath, fileID string),
) error {
	if p.store == nil || strings.TrimSpace(oldRel) == "" {
		return nil
	}
	prefix := config.CleanPosixPath(strings.TrimRight(task.Src, "/") + "/" + strings.Trim(oldRel, "/"))
	recs, err := p.store.ListFilesByPrefix(ctx, task.ID, prefix)
	if err != nil {
		return fmt.Errorf("按目录前缀查询已索引文件失败: %w", err)
	}
	for _, rec := range recs {
		recordDelete(rec.SrcPath, rec.FileID)
	}
	return nil
}

func (p *Provider) enumerateSubtree(
	ctx context.Context,
	driveID string,
	root folderNode,
	task *config.TaskConfig,
	videoExts, metaExts map[string]bool,
	visited map[string]bool,
) ([]source.Entry, map[string]string, error) {
	queue := []folderNode{root}
	visited[root.id] = true
	folders := map[string]string{}
	if root.rel != "" {
		folders[root.id] = root.rel
	}
	var entries []source.Entry

	for len(queue) > 0 {
		node := queue[0]
		queue = queue[1:]
		children, err := p.listFolderChildren(ctx, driveID, node, task, func(f driveFile) error {
			if entry, ok := buildDriveEntry(task, f, node.rel, videoExts, metaExts); ok {
				entries = append(entries, entry)
			}
			return nil
		})
		if err != nil {
			return nil, nil, err
		}
		for _, ch := range children {
			if !visited[ch.id] {
				visited[ch.id] = true
				if ch.rel != "" {
					folders[ch.id] = ch.rel
				}
				queue = append(queue, ch)
			}
		}
	}
	return entries, folders, nil
}

func (p *Provider) collectFileChange(
	ctx context.Context,
	task *config.TaskConfig,
	walker *changeWalker,
	ch changeItem,
	videoExts map[string]bool,
	metaExts map[string]bool,
	recordDelete func(srcPath, fileID string),
	recordUpsert func(source.Entry),
) error {
	fileID := changeFileID(ch)
	if fileID == "" {
		return nil
	}

	// 删除、回收站或文件体缺失：按本地索引中的 file_id 发出删除事件。
	if ch.Removed || ch.File == nil || ch.File.Trashed {
		if p.store == nil {
			return nil
		}
		rec, err := p.store.GetFileByID(ctx, task.ID, fileID)
		if err != nil {
			return fmt.Errorf("查询本地索引失败: %w", err)
		}
		if rec != nil {
			recordDelete(rec.SrcPath, rec.FileID)
		}
		return nil
	}

	f := *ch.File
	if !isSafeDriveName(f.Name) {
		return nil
	}

	inSubtree, relDir, err := walker.resolveInSubtree(ctx, f, false)
	if err != nil {
		return err
	}
	if !inSubtree || shouldSkipDir(relDir, task.ExcludeKeywords) {
		if p.store == nil {
			return nil
		}
		rec, err := p.store.GetFileByID(ctx, task.ID, fileID)
		if err != nil {
			return fmt.Errorf("查询本地索引失败: %w", err)
		}
		if rec != nil {
			recordDelete(rec.SrcPath, rec.FileID)
		}
		return nil
	}

	var existing *store.FileRecord
	if p.store != nil {
		rec, err := p.store.GetFileByID(ctx, task.ID, fileID)
		if err != nil {
			return fmt.Errorf("查询本地索引失败: %w", err)
		}
		existing = rec
	}

	entry, ok := buildDriveEntry(task, f, relDir, videoExts, metaExts)
	if !ok {
		if existing != nil {
			recordDelete(existing.SrcPath, existing.FileID)
		}
		return nil
	}
	if existing != nil && existing.SrcPath != entry.SrcPath {
		recordDelete(existing.SrcPath, existing.FileID)
	}
	recordUpsert(entry)
	return nil
}

func buildDriveEntry(task *config.TaskConfig, f driveFile, relDir string, videoExts, metaExts map[string]bool) (source.Entry, bool) {
	if !isSafeDriveName(f.Name) {
		return source.Entry{}, false
	}
	rel := joinRelPath(relDir, f.Name)
	ext := strings.ToLower(path.Ext(f.Name))
	if ext == "" || ext == ".strm" {
		return source.Entry{}, false
	}
	isVideo := videoExts[ext]
	isMeta := !isVideo && metaExts[ext]
	if !isVideo && !isMeta {
		return source.Entry{}, false
	}
	return source.Entry{
		Kind:       source.KindUpsert,
		SrcPath:    config.CleanPosixPath(strings.TrimRight(task.Src, "/") + "/" + rel),
		RelPath:    rel,
		Size:       parseDriveSize(f.Size),
		ModTime:    parseDriveModTime(f.ModifiedTime),
		FileID:     f.ID,
		IsMetadata: isMeta,
	}, true
}

func parseDriveSize(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0
	}
	return n
}

func parseDriveModTime(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	t, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return 0
	}
	return t.Unix()
}

func buildExtSet(in, fallback []string) map[string]bool {
	src := in
	if len(src) == 0 {
		src = fallback
	}
	out := make(map[string]bool, len(src))
	for _, raw := range src {
		for _, part := range strings.Split(raw, ",") {
			ext := strings.ToLower(strings.TrimSpace(part))
			if ext == "" {
				continue
			}
			if !strings.HasPrefix(ext, ".") {
				ext = "." + ext
			}
			out[ext] = true
		}
	}
	if len(out) == 0 {
		for _, raw := range fallback {
			ext := strings.ToLower(strings.TrimSpace(raw))
			if ext != "" {
				if !strings.HasPrefix(ext, ".") {
					ext = "." + ext
				}
				out[ext] = true
			}
		}
	}
	return out
}

func joinRelPath(dir, name string) string {
	dir = strings.Trim(strings.ReplaceAll(dir, `\`, "/"), "/")
	name = strings.TrimPrefix(strings.ReplaceAll(name, `\`, "/"), "/")
	switch {
	case dir == "":
		return name
	case name == "":
		return dir
	default:
		return dir + "/" + name
	}
}

func isSafeDriveName(name string) bool {
	if name == "" || name == "." || name == ".." {
		return false
	}
	return !strings.ContainsAny(name, "/\\\x00")
}

func shouldSkipDir(rel string, keywords []string) bool {
	if len(keywords) == 0 {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(rel, `\`, "/"))
	for _, kw := range keywords {
		k := strings.ToLower(strings.TrimSpace(kw))
		if k != "" && strings.Contains(lower, k) {
			return true
		}
	}
	return false
}
