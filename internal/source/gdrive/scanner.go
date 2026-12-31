package gdrive

import (
	"context"
	"errors"
	"fmt"
	"net/http"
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
	"golang.org/x/text/unicode/norm"
)

const (
	shortcutMimeType           = "application/vnd.google-apps.shortcut"
	flatSubtreeFolderThreshold = 200
	flatSubtreeRatioThreshold  = 0.20
	maxORQueryEncodedBytes     = 3000
	maxORParentsPerBatch       = 30 // 单批上限 30 父目录，使绝大多数 OR 查询命单页 pageSize=1000
	maxCollisionDetailLogs     = 20 // 单轮最多详打 20 条重名文件碰撞日志，避免上千重复文件刷屏
	maxIncrementalPages        = 50
	maxIncrementalChanges      = 50000
)

// flatMaxFoldersForSerialFiles 控制 Shared Drive 根目录 Step 2 从单流串行切换为 N 并发 OR 批量拉取文件的目录数阈值（测试可覆写）。
var flatMaxFoldersForSerialFiles = 2000

type shortcutDetails struct {
	TargetID       string `json:"targetId"`
	TargetMimeType string `json:"targetMimeType"`
}

type driveFile struct {
	ID              string           `json:"id"`
	Name            string           `json:"name"`
	MimeType        string           `json:"mimeType"`
	Parents         []string         `json:"parents"`
	Size            string           `json:"size"`
	ModifiedTime    string           `json:"modifiedTime"`
	Trashed         bool             `json:"trashed"`
	ShortcutDetails *shortcutDetails `json:"shortcutDetails,omitempty"`
}

type filesListResponse struct {
	NextPageToken    string      `json:"nextPageToken"`
	IncompleteSearch bool        `json:"incompleteSearch"`
	Files            []driveFile `json:"files"`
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

// EmitsMetadata 标识 GDrive 数据源在单遍扫描中已直接产出伴生元数据条目。
func (p *Provider) EmitsMetadata() bool {
	return true
}

func isShortcut(f driveFile) bool {
	return f.MimeType == shortcutMimeType || f.ShortcutDetails != nil
}

func normalizeUnicodePath(rel string) string {
	if rel == "" {
		return ""
	}
	return norm.NFC.String(rel)
}

// Scan 扫描 Google Drive 任务源目录：
// - Shared Drive 根目录 / 大子树：startPageToken 前置 -> 扁平目录图 + 扁平文件流 -> 扫后 Changes overlay 收敛；
// - My Drive / Shared Drive 小子树：Work-Stealing 无层屏障 + 动态 q 字节预算 OR 批量 BFS；
// - 增量模式：预加载 gdrive_folders 消解串行父链查询，超 50 页/5 万条自动安全回退快速全量扫描。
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
	summary := source.ScanSummary{
		FullScan: true,
		ScanMode: "full",
		DriveID:  res.DriveID,
		FolderID: res.FolderID,
	}
	// 全量扫描前获取 startPageToken 作为一致性窗口起点
	startToken, err := p.getStartPageToken(ctx, res.DriveID)
	if err != nil {
		return summary, fmt.Errorf("获取 GDrive 起始 ChangeToken 失败: %w", err)
	}
	summary.NextChangeToken = startToken

	cfg := p.configSnapshot()
	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = 1
	}
	if workers > config.MaxGDriveWorkers {
		workers = config.MaxGDriveWorkers
	}

	// 路径 A：Shared Drive 根目录或低并发模式进入扁平目录图探测（大根目录超 2000 目录且高并发时 Step 2 自动切并行 OR 批量）；
	// 路径 B：My Drive 及高并发 Shared Drive 非根子树（如 29k 目录的 /Media-A）直接走 20 并发动态 OR 批量 BFS，
	// 避免单流串行翻页扫全盘无关目录与 300MB+ 常驻 map 内存爆炸。
	if res.DriveID != "" && (res.FolderID == res.DriveID || workers < 4) {
		return p.scanFullSharedFlat(ctx, task, res, startToken, emit)
	}
	return p.scanFullBatchedBFS(ctx, task, res, startToken, emit)
}

type emittedDriveFile struct {
	relPath string
	collKey string
	file    driveFile
}

// canonicalCollisionKey 按最终落盘目标归属生成完整 Unicode NFC + Case Folding 碰撞键：
// - 视频条目归属到不含原扩展名的 .strm 目标路径（检测 Movie.mkv vs Movie.mp4 及 Σ/ς、ﬀ/ff、NFD/NFC 碰撞）；
// - 伴生元数据条目归属到完整相对路径。
func canonicalCollisionKey(entry source.Entry) string {
	if entry.IsMetadata {
		return store.NormalizePathKey(entry.RelPath)
	}
	stem := strings.TrimSuffix(entry.RelPath, path.Ext(entry.RelPath))
	return store.NormalizePathKey(stem) + ".strm"
}

// scanFullSharedFlat 实现 Shared Drive 扁平快速全量闭环：
// 1. 扁平读取全盘目录并建父边 DAG、检测环、计算目标根可达集合 S；
// 2. 若目标子树过小则自动委托给路径 B 避免浪费；
// 3. 扁平流式读取非文件夹对象，跳过 Shortcut，未知父节点进入 quarantine；
// 4. 从 startToken 连续拉取 Changes overlay 收敛扫描窗口期变更与 quarantine；
// 5. 任何 incompleteSearch / 环 / 无法解析的孤儿节点 / overlay 错误一律计入 ListErrors (fail-closed)。
func (p *Provider) scanFullSharedFlat(
	ctx context.Context,
	task *config.TaskConfig,
	res *ResolveResult,
	startToken string,
	emit func(source.Entry) error,
) (source.ScanSummary, error) {
	summary := source.ScanSummary{
		FullScan:        true,
		ScanMode:        "full",
		DriveID:         res.DriveID,
		FolderID:        res.FolderID,
		NextChangeToken: startToken,
	}
	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.ActiveCompanionExtensions(), nil)
	excludeKWs := buildLowerKeywords(task.ExcludeKeywords)

	var listErrors atomic.Int64
	var duplicateCollisions atomic.Int64
	var scanned atomic.Int64

	cfg := p.configSnapshot()
	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = 1
	}
	if workers > config.MaxGDriveWorkers {
		workers = config.MaxGDriveWorkers
	}

	// Step 1: 扁平拉取 Shared Drive 全部可见目录
	allFolders := make(map[string]driveFile, 256)
	pageToken := ""
	for {
		if err := ctx.Err(); err != nil {
			summary.ListErrors = listErrors.Load()
			return summary, err
		}
		params := url.Values{
			"q":                         {fmt.Sprintf("mimeType = '%s' and trashed = false", folderMimeType)},
			"fields":                    {"nextPageToken,incompleteSearch,files(id,name,parents)"},
			"pageSize":                  {"1000"},
			"spaces":                    {"drive"},
			"corpora":                   {"drive"},
			"driveId":                   {res.DriveID},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
		}
		if pageToken != "" {
			params.Set("pageToken", pageToken)
		}
		var resp filesListResponse
		if err := p.apiGetJSON(ctx, "/files", params, &resp); err != nil {
			summary.ListErrors = listErrors.Load() + 1
			return summary, fmt.Errorf("扁平拉取 Shared Drive 目录失败: %w", err)
		}
		if resp.IncompleteSearch {
			listErrors.Add(1)
		}
		for _, f := range resp.Files {
			if strings.TrimSpace(f.ID) == "" || !isSafeDriveName(f.Name) {
				continue
			}
			f.MimeType = folderMimeType
			allFolders[f.ID] = f
		}
		if strings.TrimSpace(resp.NextPageToken) == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	// 构建可达目录 DAG、检测环及同名兄弟文件夹归属碰撞（修复 B2）
	reachable, excludedFolders, hasCycle, hasFolderClash := buildReachableFolderGraph(res.FolderID, allFolders, excludeKWs)
	if hasCycle || hasFolderClash {
		listErrors.Add(1)
	}

	// 若为 Shared Drive 内的非根极小子树（且 Step 1 无错误），自动委托路径 B（动态 OR 批量 BFS），避免全盘拉取浪费
	useFlat := res.FolderID == res.DriveID ||
		listErrors.Load() > 0 ||
		len(reachable) >= flatSubtreeFolderThreshold ||
		(len(allFolders) >= flatSubtreeFolderThreshold && float64(len(reachable))/float64(len(allFolders)) >= flatSubtreeRatioThreshold)
	if !useFlat {
		return p.scanFullBatchedBFS(ctx, task, res, startToken, emit)
	}

	// 超大 Shared Drive 根目录（>2000 可达目录且 workers>=4）：释放全盘原始目录图，Step 2 切换 N 并发 OR 批量拉取文件，
	// 避免单流串行翻页 100 万对象与常驻 300MB+ emittedByID/lowerOwner 引发 OOM。
	if len(reachable) > flatMaxFoldersForSerialFiles && workers >= 4 {
		allFolders = nil
		excludedFolders = nil
		return p.scanSharedFoldersParallelFiles(ctx, task, res, startToken, reachable, workers, &scanned, &listErrors, &duplicateCollisions, emit)
	}

	// Step 2: 扁平拉取非文件夹对象（适用于中小 Shared Drive 或低并发场景）
	// 在 Step 2 内按 (RelPath, FileID) 确定性选出每个 collKey 的唯一胜出者，并在翻页结束后按确定性顺序一次性产出，
	// 确保跨次全量扫描与 Google Drive 返回顺序无关，且绝不先产出败者再发生内容/索引漂移。
	type flatWinner struct {
		entry   source.Entry
		collKey string
		file    driveFile
	}
	winnersByKey := make(map[string]flatWinner)
	var quarantine []driveFile

	collectFlatCandidate := func(f driveFile, relDir string) {
		entry, ok := buildDriveEntryNormalized(task, f, relDir, videoExts, metaExts)
		if !ok {
			return
		}
		collKey := canonicalCollisionKey(entry)
		if prev, clash := winnersByKey[collKey]; clash {
			if prev.file.ID == f.ID {
				// 跨页分页漂移返回同一 file_id，静默去重不计碰撞
				return
			}
			n := duplicateCollisions.Add(1)
			better := entry.RelPath < prev.entry.RelPath || (entry.RelPath == prev.entry.RelPath && f.ID < prev.file.ID)
			winnerID, skippedID, skippedRel := prev.file.ID, f.ID, entry.RelPath
			if better {
				winnerID, skippedID, skippedRel = f.ID, prev.file.ID, prev.entry.RelPath
				winnersByKey[collKey] = flatWinner{entry: entry, collKey: collKey, file: f}
			}
			if p.log != nil && n <= maxCollisionDetailLogs {
				p.log.Log("WARN", "检测到同目录目标 STRM/伴生重复文件碰撞，已保留确定性胜出者并跳过重复项", map[string]any{
					"task":       task.Name,
					"rel_path":   skippedRel,
					"target_key": collKey,
					"winner_id":  winnerID,
					"skipped_id": skippedID,
				})
			}
			return
		}
		winnersByKey[collKey] = flatWinner{entry: entry, collKey: collKey, file: f}
	}

	pageToken = ""
	for {
		if err := ctx.Err(); err != nil {
			summary.ScannedEntries = scanned.Load()
			summary.ListErrors = listErrors.Load()
			return summary, err
		}
		params := url.Values{
			"q":                         {fmt.Sprintf("mimeType != '%s' and trashed = false", folderMimeType)},
			"fields":                    {"nextPageToken,incompleteSearch,files(id,name,mimeType,parents,size,modifiedTime,shortcutDetails)"},
			"pageSize":                  {"1000"},
			"spaces":                    {"drive"},
			"corpora":                   {"drive"},
			"driveId":                   {res.DriveID},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
		}
		if pageToken != "" {
			params.Set("pageToken", pageToken)
		}
		var resp filesListResponse
		if err := p.apiGetJSON(ctx, "/files", params, &resp); err != nil {
			summary.ScannedEntries = scanned.Load()
			summary.ListErrors = listErrors.Load() + 1
			return summary, fmt.Errorf("扁平拉取 Shared Drive 文件失败: %w", err)
		}
		if resp.IncompleteSearch {
			listErrors.Add(1)
		}
		for _, f := range resp.Files {
			if isShortcut(f) || !isSafeDriveName(f.Name) {
				continue
			}
			relDir, state := resolveCanonicalParentDir(f.Parents, reachable, excludedFolders, allFolders, res.DriveID, res.FolderID, f.Name, excludeKWs)
			switch state {
			case parentResolvedReachable:
				collectFlatCandidate(f, relDir)
			case parentResolvedOutside:
				continue
			case parentUnknownQuarantine:
				quarantine = append(quarantine, f)
			}
		}
		if strings.TrimSpace(resp.NextPageToken) == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	// 按确定性顺序产出全部唯一胜出者，并构建供 Step 3 overlay 使用的 emittedByID / lowerOwner
	orderedWinners := make([]flatWinner, 0, len(winnersByKey))
	for _, w := range winnersByKey {
		orderedWinners = append(orderedWinners, w)
	}
	sort.Slice(orderedWinners, func(i, j int) bool {
		if orderedWinners[i].collKey != orderedWinners[j].collKey {
			return orderedWinners[i].collKey < orderedWinners[j].collKey
		}
		if orderedWinners[i].entry.RelPath != orderedWinners[j].entry.RelPath {
			return orderedWinners[i].entry.RelPath < orderedWinners[j].entry.RelPath
		}
		return orderedWinners[i].file.ID < orderedWinners[j].file.ID
	})
	emittedByID := make(map[string]emittedDriveFile, len(orderedWinners))
	lowerOwner := make(map[string]string, len(orderedWinners))
	for _, w := range orderedWinners {
		if err := emit(w.entry); err != nil {
			summary.ScannedEntries = scanned.Load()
			summary.ListErrors = listErrors.Load()
			summary.DuplicateCollisions = duplicateCollisions.Load()
			return summary, err
		}
		emittedByID[w.file.ID] = emittedDriveFile{relPath: w.entry.RelPath, collKey: w.collKey, file: w.file}
		lowerOwner[w.collKey] = w.file.ID
		scanned.Add(1)
	}
	winnersByKey = nil
	orderedWinners = nil

	// Step 3: 扫后 Changes overlay 收敛（从扫描前的 startToken 连续读至 endToken，补齐窗口期新建/改名/移动/删除与 quarantine）
	endToken, overlayErr := p.applyPostScanChangesOverlay(
		ctx, task, res, startToken, allFolders, &reachable, &excludedFolders,
		quarantine, emittedByID, lowerOwner, videoExts, metaExts, excludeKWs,
		emit, &scanned, &listErrors,
	)
	if overlayErr != nil {
		var ef *emitFailure
		if errors.As(overlayErr, &ef) {
			summary.ScannedEntries = scanned.Load()
			summary.ListErrors = listErrors.Load()
			return summary, ef.err
		}
		listErrors.Add(1)
		if p.log != nil {
			p.log.Log("WARN", "全量扫描后 Changes overlay 收敛失败，已熔断跳过 GC 与游标推进", map[string]any{
				"task":  task.Name,
				"error": overlayErr.Error(),
			})
		}
	} else if endToken != "" {
		summary.NextChangeToken = endToken
	}

	summary.ScannedEntries = scanned.Load()
	summary.ListErrors = listErrors.Load()
	summary.DuplicateCollisions = duplicateCollisions.Load()

	// Step 4: 持久化可达文件夹映射（不含根目录 ""）；延迟提交模式下挂至 summary.CommitFolders 与 ChangeToken 共享成功屏障
	if p.store != nil && !source.IsDryRun(ctx) {
		discovered := make(map[string]string, len(reachable))
		for fid, rel := range reachable {
			if fid != res.FolderID && rel != "" {
				discovered[fid] = rel
			}
		}
		replaceAll := summary.ListErrors == 0
		commitFn := func(commitCtx context.Context) error {
			if replaceAll {
				return p.store.ReplaceGDriveFolders(commitCtx, task.ID, discovered)
			}
			return p.store.UpsertGDriveFolders(commitCtx, task.ID, discovered)
		}
		if source.IsDeferredFolderCommit(ctx) {
			summary.CommitFolders = commitFn
		} else if fErr := commitFn(ctx); fErr != nil {
			summary.ListErrors++
			return summary, fmt.Errorf("持久化 GDrive 文件夹映射失败: %w", fErr)
		}
	}
	return summary, nil
}

type parentResolveState int

const (
	parentResolvedReachable parentResolveState = iota
	parentResolvedOutside
	parentUnknownQuarantine
)

func resolveCanonicalParentDir(
	parents []string,
	reachable map[string]string,
	excluded map[string]bool,
	allFolders map[string]driveFile,
	driveID, rootID, fileName string,
	excludeKWs []string,
) (string, parentResolveState) {
	if len(parents) == 0 {
		return "", parentUnknownQuarantine
	}
	var candidates []string
	sawKnownOutside := false
	for _, pid := range parents {
		if rel, ok := reachable[pid]; ok {
			full := normalizeUnicodePath(joinRelPath(rel, fileName))
			if !matchesExcludeLower(full, excludeKWs) {
				candidates = append(candidates, rel)
			} else {
				sawKnownOutside = true
			}
			continue
		}
		if excluded[pid] || pid == driveID {
			sawKnownOutside = true
			continue
		}
		if _, known := allFolders[pid]; known {
			sawKnownOutside = true
		}
	}
	if len(candidates) > 0 {
		sort.Strings(candidates)
		return candidates[0], parentResolvedReachable
	}
	if sawKnownOutside {
		return "", parentResolvedOutside
	}
	return "", parentUnknownQuarantine
}

func buildReachableFolderGraph(rootID string, allFolders map[string]driveFile, excludeKWs []string) (reachable map[string]string, excluded map[string]bool, hasCycle bool, hasFolderClash bool) {
	childrenByParent := make(map[string][]driveFile, len(allFolders))
	for _, f := range allFolders {
		for _, pid := range f.Parents {
			childrenByParent[pid] = append(childrenByParent[pid], f)
		}
	}
	// 确定性排序子节点保证多父路径与同名目录胜出者选择稳定
	for pid := range childrenByParent {
		list := childrenByParent[pid]
		sort.Slice(list, func(i, j int) bool {
			ni, nj := normalizeUnicodePath(list[i].Name), normalizeUnicodePath(list[j].Name)
			if ni != nj {
				return ni < nj
			}
			return list[i].ID < list[j].ID
		})
	}

	reachable = map[string]string{rootID: ""}
	dirLowerOwner := map[string]string{"": rootID}
	excluded = make(map[string]bool)
	queue := []string{rootID}

	for len(queue) > 0 {
		curID := queue[0]
		queue = queue[1:]
		curRel := reachable[curID]

		for _, child := range childrenByParent[curID] {
			if child.ID == rootID {
				hasCycle = true
				continue
			}
			childRel := normalizeUnicodePath(joinRelPath(curRel, child.Name))
			if matchesExcludeLower(childRel, excludeKWs) {
				excluded[child.ID] = true
				continue
			}
			lowRel := store.NormalizePathKey(childRel)
			if ownerID, dup := dirLowerOwner[lowRel]; dup && ownerID != child.ID {
				// 禁止不同 folder_id 共用同一 Unicode Case Folding 规范目录路径（防止同名文件夹互相前缀误删，修复 B2/H3）
				hasFolderClash = true
				continue
			}
			if prevRel, seen := reachable[child.ID]; seen {
				// 若出现父子祖先自指环则记为环
				if prevRel == "" || strings.HasPrefix(curRel, prevRel+"/") || curRel == prevRel {
					hasCycle = true
					continue
				}
				if childRel < prevRel {
					if prevLow := store.NormalizePathKey(prevRel); dirLowerOwner[prevLow] == child.ID {
						delete(dirLowerOwner, prevLow)
					}
					reachable[child.ID] = childRel
					dirLowerOwner[lowRel] = child.ID
				}
				continue
			}
			reachable[child.ID] = childRel
			dirLowerOwner[lowRel] = child.ID
			queue = append(queue, child.ID)
		}
	}
	return reachable, excluded, hasCycle, hasFolderClash
}

func (p *Provider) applyPostScanChangesOverlay(
	ctx context.Context,
	task *config.TaskConfig,
	res *ResolveResult,
	startToken string,
	allFolders map[string]driveFile,
	reachable *map[string]string,
	excludedFolders *map[string]bool,
	quarantine []driveFile,
	emittedByID map[string]emittedDriveFile,
	lowerOwner map[string]string,
	videoExts, metaExts map[string]bool,
	excludeKWs []string,
	emit func(source.Entry) error,
	scanned *atomic.Int64,
	listErrors *atomic.Int64,
) (string, error) {
	pageToken := startToken
	endToken := startToken
	latestByID := make(map[string]changeItem)
	var idOrder []string

	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		params := url.Values{
			"pageToken":                 {pageToken},
			"pageSize":                  {"1000"},
			"fields":                    {"nextPageToken,newStartPageToken,changes(fileId,removed,changeType,file(id,name,mimeType,parents,size,modifiedTime,trashed,shortcutDetails))"},
			"includeRemoved":            {"true"},
			"supportsAllDrives":         {"true"},
			"includeItemsFromAllDrives": {"true"},
			"driveId":                   {res.DriveID},
		}
		var resp changesListResponse
		if err := p.apiGetJSON(ctx, "/changes", params, &resp); err != nil {
			return "", err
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
			endToken = resp.NextPageToken
			continue
		}
		if strings.TrimSpace(resp.NewStartPageToken) != "" {
			endToken = resp.NewStartPageToken
		}
		break
	}

	// 记录 Step 1/2 时的既有目录 ID 集合：仅既有目录（原在监控范围外或被排除）新进入可达集合时才可能含未出现在 changes 中的旧后代
	oldFolderIDs := make(map[string]struct{}, len(allFolders))
	for fid := range allFolders {
		oldFolderIDs[fid] = struct{}{}
	}

	// 将窗口期内新增/变更/删除的文件夹合入目录图后重算可达集合
	foldersMutated := false
	for _, fid := range idOrder {
		ch := latestByID[fid]
		if ch.Removed || ch.File == nil || ch.File.Trashed {
			if _, ok := allFolders[fid]; ok {
				delete(allFolders, fid)
				foldersMutated = true
			}
			continue
		}
		if ch.File.MimeType == folderMimeType {
			if isSafeDriveName(ch.File.Name) {
				allFolders[fid] = *ch.File
				foldersMutated = true
			} else if _, ok := allFolders[fid]; ok {
				delete(allFolders, fid)
				foldersMutated = true
			}
		}
	}
	var newlyReachable []folderNode
	if foldersMutated {
		oldReachable := *reachable
		newReach, newExcl, hasCycle, hasFolderClash := buildReachableFolderGraph(res.FolderID, allFolders, excludeKWs)
		if hasCycle || hasFolderClash {
			listErrors.Add(1)
		}
		for fid, rel := range newReach {
			if fid == res.FolderID || rel == "" {
				continue
			}
			// 仅对扫描前已存在（原在范围外或被排除）且新进入可达集合的目录执行子树枚举；
			// 窗口期新建目录的所有文件（新建或移入）必然出现在 changes/quarantine，无需额外列举。
			if _, existedReach := oldReachable[fid]; !existedReach {
				if _, existedBefore := oldFolderIDs[fid]; existedBefore {
					newlyReachable = append(newlyReachable, folderNode{id: fid, rel: rel})
				}
			}
		}
		sort.Slice(newlyReachable, func(i, j int) bool {
			di := strings.Count(newlyReachable[i].rel, "/")
			dj := strings.Count(newlyReachable[j].rel, "/")
			if di != dj {
				return di < dj
			}
			return newlyReachable[i].rel < newlyReachable[j].rel
		})
		*reachable = newReach
		*excludedFolders = newExcl
	}

	// 复核 quarantine 中的未知父目录文件
	quarantineHandled := make(map[string]bool)
	for _, qf := range quarantine {
		touched := false
		if ch, ok := latestByID[qf.ID]; ok {
			touched = true
			if ch.Removed || ch.File == nil || ch.File.Trashed {
				quarantineHandled[qf.ID] = true
				continue
			}
			qf = *ch.File
		}
		if isShortcut(qf) || !isSafeDriveName(qf.Name) {
			if touched {
				quarantineHandled[qf.ID] = true
			}
			continue
		}
		relDir, state := resolveCanonicalParentDir(qf.Parents, *reachable, *excludedFolders, allFolders, res.DriveID, res.FolderID, qf.Name, excludeKWs)
		switch state {
		case parentResolvedReachable:
			entry, ok := buildDriveEntryNormalized(task, qf, relDir, videoExts, metaExts)
			if !ok {
				if touched {
					quarantineHandled[qf.ID] = true
				}
				continue
			}
			if prev, dup := emittedByID[qf.ID]; dup && prev.relPath == entry.RelPath {
				if touched {
					quarantineHandled[qf.ID] = true
				}
				continue
			}
			collKey := canonicalCollisionKey(entry)
			if owner, dup := lowerOwner[collKey]; dup && owner != qf.ID {
				listErrors.Add(1)
				if touched {
					quarantineHandled[qf.ID] = true
				}
				continue
			}
			if err := emit(entry); err != nil {
				return "", &emitFailure{err: err}
			}
			emittedByID[qf.ID] = emittedDriveFile{relPath: entry.RelPath, collKey: collKey, file: qf}
			lowerOwner[collKey] = qf.ID
			scanned.Add(1)
			if touched {
				quarantineHandled[qf.ID] = true
			}
		case parentResolvedOutside:
			if touched {
				quarantineHandled[qf.ID] = true
			}
			continue
		case parentUnknownQuarantine:
			// 经 Changes overlay 后仍无法解析父链 -> fail-closed 计入 ListErrors
			listErrors.Add(1)
			if touched {
				quarantineHandled[qf.ID] = true
			}
		}
	}

	// 应用窗口期文件与目录变更（先处理纯删除释放占位，再对移动/新增统一做目标碰撞预检，冲突时绝不先删旧 STRM，修复 H2/H4）
	var overlayDeletes []source.Entry
	emitDeleteForID := func(fid string) {
		if prev, wasEmitted := emittedByID[fid]; wasEmitted {
			overlayDeletes = append(overlayDeletes, source.Entry{
				Kind:    source.KindDelete,
				SrcPath: config.CleanPosixPath(strings.TrimRight(task.Src, "/") + "/" + prev.relPath),
				FileID:  fid,
			})
			delete(emittedByID, fid)
			if lowerOwner[prev.collKey] == fid {
				delete(lowerOwner, prev.collKey)
			}
		}
	}

	type pendingOverlayUpsert struct {
		fid        string
		file       driveFile
		entry      source.Entry
		hasOld     bool
		oldRel     string
		oldCollKey string
	}
	var candidateUpserts []pendingOverlayUpsert
	queuedCandidateID := make(map[string]bool)

	// 1) 若窗口期有文件夹从监控范围外移入或解除排除，枚举全部新增可达子树补齐后代文件（修复 H2）
	if len(newlyReachable) > 0 {
		enumerated := make(map[string]bool)
		for _, nr := range newlyReachable {
			if enumerated[nr.id] {
				continue
			}
			subEntries, _, subErr := p.enumerateSubtree(ctx, res.DriveID, nr, task, videoExts, metaExts, excludeKWs, enumerated)
			if subErr != nil {
				if ctx.Err() != nil {
					return "", ctx.Err()
				}
				listErrors.Add(1)
				continue
			}
			for _, se := range subEntries {
				if se.FileID == "" {
					continue
				}
				if _, inChanges := latestByID[se.FileID]; inChanges {
					continue
				}
				if queuedCandidateID[se.FileID] {
					continue
				}
				if prev, dup := emittedByID[se.FileID]; dup {
					if prev.relPath == se.RelPath {
						continue
					}
					candidateUpserts = append(candidateUpserts, pendingOverlayUpsert{
						fid: se.FileID, file: prev.file, entry: se,
						hasOld: true, oldRel: prev.relPath, oldCollKey: prev.collKey,
					})
				} else {
					candidateUpserts = append(candidateUpserts, pendingOverlayUpsert{
						fid: se.FileID, entry: se,
					})
				}
				queuedCandidateID[se.FileID] = true
			}
		}
	}

	// 2) 若窗口期发生文件夹改名/移动/删除/排除，重算已产出但未单独出现在 changes 中的所有后代文件路径
	if foldersMutated {
		emittedIDs := make([]string, 0, len(emittedByID))
		for fid := range emittedByID {
			if _, inChanges := latestByID[fid]; !inChanges && !queuedCandidateID[fid] {
				emittedIDs = append(emittedIDs, fid)
			}
		}
		sort.Strings(emittedIDs)
		for _, fid := range emittedIDs {
			em := emittedByID[fid]
			relDir, state := resolveCanonicalParentDir(em.file.Parents, *reachable, *excludedFolders, allFolders, res.DriveID, res.FolderID, em.file.Name, excludeKWs)
			switch state {
			case parentUnknownQuarantine:
				listErrors.Add(1)
			case parentResolvedOutside:
				emitDeleteForID(fid)
			case parentResolvedReachable:
				entry, ok := buildDriveEntryNormalized(task, em.file, relDir, videoExts, metaExts)
				if !ok {
					emitDeleteForID(fid)
					continue
				}
				if entry.RelPath != em.relPath {
					candidateUpserts = append(candidateUpserts, pendingOverlayUpsert{
						fid: fid, file: em.file, entry: entry,
						hasOld: true, oldRel: em.relPath, oldCollKey: em.collKey,
					})
					queuedCandidateID[fid] = true
				}
			}
		}
	}

	// 3) 处理 changes 窗口内的显式文件变更（纯删除立即释放占位，移动/改名延后到碰撞预检通过后再删旧路径）
	for _, fid := range idOrder {
		if quarantineHandled[fid] {
			continue
		}
		ch := latestByID[fid]
		if ch.Removed || ch.File == nil || ch.File.Trashed {
			emitDeleteForID(fid)
			continue
		}
		if ch.File.MimeType == folderMimeType {
			emitDeleteForID(fid)
			continue
		}
		f := *ch.File
		if isShortcut(f) || !isSafeDriveName(f.Name) {
			emitDeleteForID(fid)
			continue
		}
		relDir, state := resolveCanonicalParentDir(f.Parents, *reachable, *excludedFolders, allFolders, res.DriveID, res.FolderID, f.Name, excludeKWs)
		if state == parentUnknownQuarantine {
			listErrors.Add(1)
			continue
		}
		if state == parentResolvedOutside {
			emitDeleteForID(fid)
			continue
		}
		entry, ok := buildDriveEntryNormalized(task, f, relDir, videoExts, metaExts)
		if !ok {
			emitDeleteForID(fid)
			continue
		}
		cand := pendingOverlayUpsert{fid: fid, file: f, entry: entry}
		if prev, wasEmitted := emittedByID[fid]; wasEmitted {
			cand.hasOld = true
			cand.oldRel = prev.relPath
			cand.oldCollKey = prev.collKey
		}
		candidateUpserts = append(candidateUpserts, cand)
	}

	// 4) 目标碰撞预检（不动点剔除受阻移动项，防止 A 移动受阻留原地时 B 误以为 A 已腾出旧位，修复 H4）
	blocked := make([]bool, len(candidateUpserts))
	for {
		movingAwayOwner := make(map[string]string)
		for i, item := range candidateUpserts {
			if blocked[i] {
				continue
			}
			newKey := canonicalCollisionKey(item.entry)
			if item.hasOld && item.oldCollKey != newKey {
				movingAwayOwner[item.oldCollKey] = item.fid
			}
		}
		claimed := make(map[string]string, len(candidateUpserts))
		changed := false
		for i, item := range candidateUpserts {
			if blocked[i] {
				continue
			}
			collKey := canonicalCollisionKey(item.entry)
			if firstFID, dup := claimed[collKey]; dup && firstFID != item.fid {
				blocked[i] = true
				changed = true
				continue
			}
			if owner, dup := lowerOwner[collKey]; dup && owner != item.fid && movingAwayOwner[collKey] != owner {
				blocked[i] = true
				changed = true
				continue
			}
			claimed[collKey] = item.fid
		}
		if !changed {
			break
		}
	}
	var overlayUpserts []source.Entry
	for i, item := range candidateUpserts {
		if blocked[i] {
			listErrors.Add(1)
			continue
		}
		collKey := canonicalCollisionKey(item.entry)
		if item.hasOld && item.oldRel != item.entry.RelPath {
			emitDeleteForID(item.fid)
		}
		lowerOwner[collKey] = item.fid
		emittedByID[item.fid] = emittedDriveFile{relPath: item.entry.RelPath, collKey: collKey, file: item.file}
		overlayUpserts = append(overlayUpserts, item.entry)
	}

	for _, d := range overlayDeletes {
		if err := emit(d); err != nil {
			return "", &emitFailure{err: err}
		}
		scanned.Add(1)
	}
	for _, u := range overlayUpserts {
		if err := emit(u); err != nil {
			return "", &emitFailure{err: err}
		}
		scanned.Add(1)
	}
	return endToken, nil
}

type dirCandidate struct {
	file    driveFile
	entry   source.Entry
	collKey string
}

// emitDirFilesDeterministic 对单个目录收集到的全部文件按 (collKey, RelPath, FileID) 确定性排序并执行目录内去重：
// - 同目录重名或跨扩展名同目标 .strm 碰撞稳定选出唯一胜出者，重复项计入 duplicateCollisions（不阻断 GC 与游标）；
// - Shared Drive 单父文件完全零全局 map 驻留（彻底消除 26.5 万文件 300MB+ 堆占用）；
// - My Drive 或多父文件仅用紧凑 fileID -> relPath 跟踪规范路径并支持更短路径替换。
func (p *Provider) emitDirFilesDeterministic(
	task *config.TaskConfig,
	driveID string,
	relDir string,
	files []driveFile,
	videoExts, metaExts map[string]bool,
	emitMu *sync.Mutex,
	multiParentRelByID map[string]string,
	scanned *atomic.Int64,
	duplicateCollisions *atomic.Int64,
	emit func(source.Entry) error,
) error {
	if len(files) == 0 {
		return nil
	}
	cands := make([]dirCandidate, 0, len(files))
	for _, f := range files {
		entry, ok := buildDriveEntryNormalized(task, f, relDir, videoExts, metaExts)
		if !ok {
			continue
		}
		cands = append(cands, dirCandidate{
			file:    f,
			entry:   entry,
			collKey: canonicalCollisionKey(entry),
		})
	}
	if len(cands) == 0 {
		return nil
	}
	if len(cands) > 1 {
		sort.Slice(cands, func(i, j int) bool {
			if cands[i].collKey != cands[j].collKey {
				return cands[i].collKey < cands[j].collKey
			}
			if cands[i].entry.RelPath != cands[j].entry.RelPath {
				return cands[i].entry.RelPath < cands[j].entry.RelPath
			}
			return cands[i].file.ID < cands[j].file.ID
		})
	}

	seenKey := make(map[string]string, len(cands))
	winners := make([]dirCandidate, 0, len(cands))
	for _, c := range cands {
		if ownerID, dup := seenKey[c.collKey]; dup {
			if ownerID != c.file.ID {
				n := duplicateCollisions.Add(1)
				if p.log != nil && n <= maxCollisionDetailLogs {
					p.log.Log("WARN", "检测到同目录目标 STRM/伴生重复文件碰撞，已保留确定性胜出者并跳过重复项", map[string]any{
						"task":       task.Name,
						"rel_path":   c.entry.RelPath,
						"target_key": c.collKey,
						"winner_id":  ownerID,
						"skipped_id": c.file.ID,
					})
				}
			}
			// 无论为不同 fileID 的碰撞还是跨页漂移的相同 fileID 重复条目，均跳过不二次产出
			continue
		}
		seenKey[c.collKey] = c.file.ID
		winners = append(winners, c)
	}
	if len(winners) == 0 {
		return nil
	}

	srcPrefix := strings.TrimRight(task.Src, "/") + "/"
	emitMu.Lock()
	defer emitMu.Unlock()
	for _, w := range winners {
		trackMulti := multiParentRelByID != nil && (driveID == "" || len(w.file.Parents) > 1)
		if trackMulti {
			if prevRel, dup := multiParentRelByID[w.file.ID]; dup {
				if prevRel <= w.entry.RelPath {
					continue
				}
				delEntry := source.Entry{
					Kind:    source.KindDelete,
					SrcPath: config.CleanPosixPath(srcPrefix + prevRel),
					FileID:  w.file.ID,
				}
				if err := emit(delEntry); err != nil {
					return &emitFailure{err: err}
				}
				scanned.Add(1)
			}
		}
		if err := emit(w.entry); err != nil {
			return &emitFailure{err: err}
		}
		if trackMulti {
			multiParentRelByID[w.file.ID] = w.entry.RelPath
		}
		scanned.Add(1)
	}
	return nil
}

// scanSharedFoldersParallelFiles 对超大 Shared Drive 根目录（>2000 可达目录且 workers>=4）执行 N 并发 OR 批量文件列举：
// Step 1 已获取完整可达目录集合 reachable，本阶段按每批至多 30 个目录并行请求 mimeType != folder，
// 消除单流串行翻页 100 万对象耗时与 300MB+ emittedByID/lowerOwner 堆驻留。
func (p *Provider) scanSharedFoldersParallelFiles(
	ctx context.Context,
	task *config.TaskConfig,
	res *ResolveResult,
	startToken string,
	reachable map[string]string,
	workers int,
	scanned *atomic.Int64,
	listErrors *atomic.Int64,
	duplicateCollisions *atomic.Int64,
	emit func(source.Entry) error,
) (source.ScanSummary, error) {
	summary := source.ScanSummary{
		FullScan:        true,
		ScanMode:        "full",
		DriveID:         res.DriveID,
		FolderID:        res.FolderID,
		NextChangeToken: startToken,
	}
	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.ActiveCompanionExtensions(), nil)
	excludeKWs := buildLowerKeywords(task.ExcludeKeywords)

	nodes := make([]folderNode, 0, len(reachable))
	for fid, rel := range reachable {
		nodes = append(nodes, folderNode{id: fid, rel: rel})
	}
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].rel != nodes[j].rel {
			return nodes[i].rel < nodes[j].rel
		}
		return nodes[i].id < nodes[j].id
	})

	// 按 URL 编码字节上限与 maxORParentsPerBatch 切分为并行批次
	var batches [][]folderNode
	baseEncoded := len(url.QueryEscape(fmt.Sprintf("() and mimeType != '%s' and trashed = false", folderMimeType)))
	orEncoded := len(url.QueryEscape(" or "))
	for i := 0; i < len(nodes); {
		var batch []folderNode
		enc := baseEncoded
		for i < len(nodes) && len(batch) < maxORParentsPerBatch {
			clause := fmt.Sprintf("'%s' in parents", escapeDriveQuery(nodes[i].id))
			add := len(url.QueryEscape(clause))
			if len(batch) > 0 {
				add += orEncoded
				if enc+add > maxORQueryEncodedBytes {
					break
				}
			}
			batch = append(batch, nodes[i])
			enc += add
			i++
		}
		batches = append(batches, batch)
	}

	var emitMu sync.Mutex
	multiParentRelByID := make(map[string]string)
	visitDirBatch := func(relDir string, files []driveFile) error {
		return p.emitDirFilesDeterministic(
			task, res.DriveID, relDir, files, videoExts, metaExts,
			&emitMu, multiParentRelByID, scanned, duplicateCollisions, emit,
		)
	}

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	for _, b := range batches {
		batch := b
		g.Go(func() error {
			_, err := p.listFolderBatchWithSplitFallback(gctx, res.DriveID, batch, true, task.Name, excludeKWs, listErrors, visitDirBatch)
			return err
		})
	}
	err := g.Wait()
	summary.ScannedEntries = scanned.Load()
	summary.ListErrors = listErrors.Load()
	summary.DuplicateCollisions = duplicateCollisions.Load()
	if err != nil {
		var ef *emitFailure
		if errors.As(err, &ef) {
			return summary, ef.err
		}
		return summary, err
	}

	if p.store != nil && !source.IsDryRun(ctx) {
		delete(reachable, res.FolderID)
		replaceAll := summary.ListErrors == 0
		commitFn := func(commitCtx context.Context) error {
			if replaceAll {
				return p.store.ReplaceGDriveFolders(commitCtx, task.ID, reachable)
			}
			return p.store.UpsertGDriveFolders(commitCtx, task.ID, reachable)
		}
		if source.IsDeferredFolderCommit(ctx) {
			summary.CommitFolders = commitFn
		} else if fErr := commitFn(ctx); fErr != nil {
			summary.ListErrors++
			return summary, fmt.Errorf("持久化 GDrive 文件夹映射失败: %w", fErr)
		}
	}
	return summary, nil
}

// scanFullBatchedBFS 实现 My Drive 全部任务与高并发 Shared Drive 非根子树的 Work-Stealing 动态 OR 批量 BFS：
// - 无 BFS 层屏障，按 URL 编码后 q 字节上限与 maxORParentsPerBatch 动态拼批并保持全部 worker 饱和；
// - 若多父 OR 批请求失败，自动拆分为单目录并发重试，且单批全部页完成后才产出，杜绝回退重复产出；
// - 同目录内按确定性规则去重，Shared Drive 单父文件零全局大 map 驻留（峰值 RSS <100MB）。
func (p *Provider) scanFullBatchedBFS(
	ctx context.Context,
	task *config.TaskConfig,
	res *ResolveResult,
	startToken string,
	emit func(source.Entry) error,
) (source.ScanSummary, error) {
	cfg := p.configSnapshot()
	summary := source.ScanSummary{
		FullScan:        true,
		ScanMode:        "full",
		DriveID:         res.DriveID,
		FolderID:        res.FolderID,
		NextChangeToken: startToken,
	}
	videoExts := buildExtSet(task.Extensions, config.DefaultVideoExtensions)
	metaExts := buildExtSet(task.ActiveCompanionExtensions(), nil)
	excludeKWs := buildLowerKeywords(task.ExcludeKeywords)

	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = 1
	}
	if workers > config.MaxGDriveWorkers {
		workers = config.MaxGDriveWorkers
	}

	var scanned atomic.Int64
	var listErrors atomic.Int64
	var duplicateCollisions atomic.Int64

	var emitMu sync.Mutex
	multiParentRelByID := make(map[string]string)
	visitDirBatch := func(relDir string, files []driveFile) error {
		return p.emitDirFilesDeterministic(
			task, res.DriveID, relDir, files, videoExts, metaExts,
			&emitMu, multiParentRelByID, &scanned, &duplicateCollisions, emit,
		)
	}

	visitedFolders, err := p.runDynamicORBatchBFS(ctx, res.DriveID, folderNode{id: res.FolderID}, workers, task.Name, excludeKWs, &listErrors, visitDirBatch)
	summary.ScannedEntries = scanned.Load()
	summary.ListErrors = listErrors.Load()
	summary.DuplicateCollisions = duplicateCollisions.Load()
	if err != nil {
		var ef *emitFailure
		if errors.As(err, &ef) {
			return summary, ef.err
		}
		return summary, err
	}

	if p.store != nil && !source.IsDryRun(ctx) {
		delete(visitedFolders, res.FolderID)
		replaceAll := summary.ListErrors == 0
		commitFn := func(commitCtx context.Context) error {
			if replaceAll {
				return p.store.ReplaceGDriveFolders(commitCtx, task.ID, visitedFolders)
			}
			return p.store.UpsertGDriveFolders(commitCtx, task.ID, visitedFolders)
		}
		if source.IsDeferredFolderCommit(ctx) {
			summary.CommitFolders = commitFn
		} else if fErr := commitFn(ctx); fErr != nil {
			summary.ListErrors++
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

type bfsQueueState struct {
	mu            sync.Mutex
	cond          *sync.Cond
	workers       int
	queue         []folderNode
	pending       int
	finished      bool
	visited       map[string]string // folderID -> canonical rel（直接兼作 discoveredFolders，省去双份 30k 目录 map 内存）
	dirLowerOwner map[string]string // store.NormalizePathKey(rel) -> folderID（检测同名兄弟文件夹碰撞，修复 B2/H3）
	requeueCount  map[string]int
	listErrors    *atomic.Int64
	errMu         sync.Mutex
	fatalErr      error
	cancel        context.CancelFunc
}

func (q *bfsQueueState) fail(err error) {
	q.errMu.Lock()
	if q.fatalErr == nil {
		q.fatalErr = err
	}
	q.errMu.Unlock()
	q.cancel()
	q.mu.Lock()
	if !q.finished {
		q.finished = true
		q.queue = nil
		q.cond.Broadcast()
	}
	q.mu.Unlock()
}

func (q *bfsQueueState) popBatch() ([]folderNode, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for len(q.queue) == 0 && !q.finished {
		q.cond.Wait()
	}
	if q.finished {
		return nil, false
	}
	// 动态按 URL 编码后 q 字节预算与 maxORParentsPerBatch 切批：
	// - 小目录树（<64）保持单批最多 30 个父目录合并，最少 API 次数；
	// - 大目录树（>=64）按剩余队列均分给全部 worker，确保高峰与尾段均保持 100% 并发度无长尾拖慢。
	maxCount := maxORParentsPerBatch
	if len(q.visited) >= 64 && q.workers > 1 {
		fair := (len(q.queue) + q.workers - 1) / q.workers
		if fair < maxCount {
			maxCount = max(1, fair)
		}
	}
	var batch []folderNode
	encodedBytes := len(url.QueryEscape("() and trashed = false"))
	orBytes := len(url.QueryEscape(" or "))
	for len(q.queue) > 0 && len(batch) < maxCount {
		cand := q.queue[0]
		clause := fmt.Sprintf("'%s' in parents", escapeDriveQuery(cand.id))
		addBytes := len(url.QueryEscape(clause))
		if len(batch) > 0 {
			addBytes += orBytes
			if encodedBytes+addBytes > maxORQueryEncodedBytes {
				break
			}
		}
		batch = append(batch, cand)
		encodedBytes += addBytes
		q.queue = q.queue[1:]
		// 当队列剩余目录数较小时保留并发度，不把 2 个目录合并成单请求浪费并发
		if len(q.queue) > 0 && len(q.queue) <= 4 && len(q.visited) < 16 {
			break
		}
	}
	return batch, true
}

func (q *bfsQueueState) completeBatch(consumed int, discovered []folderNode) {
	const maxFolderRequeues = 4
	q.mu.Lock()
	if !q.finished {
		for _, ch := range discovered {
			lowRel := store.NormalizePathKey(ch.rel)
			if ownerID, clash := q.dirLowerOwner[lowRel]; clash && ownerID != ch.id {
				if q.listErrors != nil {
					q.listErrors.Add(1)
				}
				continue
			}
			if prev, seen := q.visited[ch.id]; seen {
				if ch.rel < prev {
					if prevLow := store.NormalizePathKey(prev); q.dirLowerOwner[prevLow] == ch.id {
						delete(q.dirLowerOwner, prevLow)
					}
					q.visited[ch.id] = ch.rel
					q.dirLowerOwner[lowRel] = ch.id
					// 目录出现更小规范路径时重新入队传播至后代（配合 multiParentRelByID 撤销旧路径，限次防异常图震荡）
					if q.requeueCount[ch.id] < maxFolderRequeues {
						q.requeueCount[ch.id]++
						q.queue = append(q.queue, ch)
						q.pending++
					} else if q.listErrors != nil {
						q.listErrors.Add(1)
					}
				}
				continue
			}
			q.visited[ch.id] = ch.rel
			q.dirLowerOwner[lowRel] = ch.id
			q.queue = append(q.queue, ch)
			q.pending++
		}
		q.pending -= consumed
		if q.pending <= 0 {
			q.finished = true
		}
		q.cond.Broadcast()
	}
	q.mu.Unlock()
}

func (p *Provider) runDynamicORBatchBFS(
	ctx context.Context,
	driveID string,
	root folderNode,
	workers int,
	taskName string,
	excludeKWs []string,
	listErrors *atomic.Int64,
	visitDirBatch func(relDir string, files []driveFile) error,
) (map[string]string, error) {
	bfsCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	q := &bfsQueueState{
		workers:       workers,
		queue:         []folderNode{root},
		pending:       1,
		visited:       map[string]string{root.id: root.rel},
		dirLowerOwner: map[string]string{store.NormalizePathKey(root.rel): root.id},
		requeueCount:  make(map[string]int),
		listErrors:    listErrors,
		cancel:        cancel,
	}
	q.cond = sync.NewCond(&q.mu)

	stopWatch := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		select {
		case <-ctx.Done():
			q.fail(ctx.Err())
		case <-stopWatch:
		}
	}()

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for {
				batch, ok := q.popBatch()
				if !ok {
					return
				}
				children, err := p.listFolderBatchWithSplitFallback(bfsCtx, driveID, batch, false, taskName, excludeKWs, listErrors, visitDirBatch)
				if err != nil {
					var ef *emitFailure
					if errors.As(err, &ef) || bfsCtx.Err() != nil {
						q.fail(err)
						return
					}
					// 非致命目录列举错误已在 listFolderBatchWithSplitFallback 计入 listErrors
				}
				q.completeBatch(len(batch), children)
			}
		}()
	}

	wg.Wait()
	close(stopWatch)
	<-watchDone

	q.errMu.Lock()
	fatal := q.fatalErr
	q.errMu.Unlock()
	if fatal != nil {
		return q.visited, fatal
	}
	return q.visited, ctx.Err()
}

func buildORParentsQuery(batch []folderNode, filesOnly bool) string {
	var sb strings.Builder
	if len(batch) == 1 {
		sb.WriteByte('\'')
		sb.WriteString(escapeDriveQuery(batch[0].id))
		sb.WriteString("' in parents")
	} else {
		sb.WriteByte('(')
		for i, n := range batch {
			if i > 0 {
				sb.WriteString(" or ")
			}
			sb.WriteByte('\'')
			sb.WriteString(escapeDriveQuery(n.id))
			sb.WriteString("' in parents")
		}
		sb.WriteByte(')')
	}
	if filesOnly {
		sb.WriteString(" and mimeType != '")
		sb.WriteString(folderMimeType)
		sb.WriteByte('\'')
	}
	sb.WriteString(" and trashed = false")
	return sb.String()
}

// listFolderBatchWithSplitFallback 执行单批 OR 查询；若多父批失败（非 emit/cancel 错误），自动拆分为单目录并发重试以隔离故障目录。
func (p *Provider) listFolderBatchWithSplitFallback(
	ctx context.Context,
	driveID string,
	batch []folderNode,
	filesOnly bool,
	taskName string,
	excludeKWs []string,
	listErrors *atomic.Int64,
	visitDirBatch func(relDir string, files []driveFile) error,
) ([]folderNode, error) {
	children, err := p.listFolderBatch(ctx, driveID, batch, filesOnly, excludeKWs, listErrors, visitDirBatch)
	if err == nil {
		return children, nil
	}
	var ef *emitFailure
	if errors.As(err, &ef) || ctx.Err() != nil {
		return nil, err
	}
	if len(batch) == 1 {
		listErrors.Add(1)
		if p.log != nil {
			p.log.Log("WARN", "GDrive 文件夹列举失败，已跳过该文件夹", map[string]any{
				"task":      taskName,
				"folder_id": batch[0].id,
				"error":     err.Error(),
			})
		}
		return nil, nil
	}

	// 批量失败时拆分为单目录并发重试，确保单个坏目录不拖累兄弟目录
	var mu sync.Mutex
	var allChildren []folderNode
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(min(len(batch), 4))
	for _, node := range batch {
		node := node
		g.Go(func() error {
			ch, sErr := p.listFolderBatch(gctx, driveID, []folderNode{node}, filesOnly, excludeKWs, listErrors, visitDirBatch)
			if sErr != nil {
				var sef *emitFailure
				if errors.As(sErr, &sef) || gctx.Err() != nil {
					return sErr
				}
				listErrors.Add(1)
				if p.log != nil {
					p.log.Log("WARN", "GDrive 文件夹列举失败，已跳过该文件夹", map[string]any{
						"task":      taskName,
						"folder_id": node.id,
						"error":     sErr.Error(),
					})
				}
				return nil
			}
			mu.Lock()
			allChildren = append(allChildren, ch...)
			mu.Unlock()
			return nil
		})
	}
	if wErr := g.Wait(); wErr != nil {
		return nil, wErr
	}
	return allChildren, nil
}

func (p *Provider) listFolderBatch(
	ctx context.Context,
	driveID string,
	batch []folderNode,
	filesOnly bool,
	excludeKWs []string,
	listErrors *atomic.Int64,
	visitDirBatch func(relDir string, files []driveFile) error,
) ([]folderNode, error) {
	byID := make(map[string]folderNode, len(batch))
	for _, n := range batch {
		byID[n.id] = n
	}

	var children []folderNode
	filesByDir := make(map[string][]driveFile, len(batch))
	dirOrder := make([]string, 0, len(batch))
	pageToken := ""
	query := buildORParentsQuery(batch, filesOnly)

	for {
		if err := ctx.Err(); err != nil {
			return children, err
		}
		params := url.Values{
			"q":                         {query},
			"fields":                    {"nextPageToken,incompleteSearch,files(id,name,mimeType,size,modifiedTime,parents,shortcutDetails)"},
			"pageSize":                  {"1000"},
			"spaces":                    {"drive"},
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
		if resp.IncompleteSearch {
			listErrors.Add(1)
		}
		for _, f := range resp.Files {
			if isShortcut(f) || !isSafeDriveName(f.Name) {
				continue
			}
			// 解析该条目在当前批中命中的所有父目录，选出 NFC 规范化后字典序最小的合法路径
			var matchedRels []string
			if len(batch) == 1 {
				matchedRels = append(matchedRels, batch[0].rel)
			} else {
				for _, pid := range f.Parents {
					if parentNode, ok := byID[pid]; ok {
						matchedRels = append(matchedRels, parentNode.rel)
					}
				}
				if len(matchedRels) == 0 {
					continue
				}
				sort.Strings(matchedRels)
			}

			if f.MimeType == folderMimeType {
				if filesOnly {
					continue
				}
				var bestChildRel string
				for _, pr := range matchedRels {
					cand := normalizeUnicodePath(joinRelPath(pr, f.Name))
					if matchesExcludeLower(cand, excludeKWs) {
						continue
					}
					if bestChildRel == "" || cand < bestChildRel {
						bestChildRel = cand
					}
				}
				if bestChildRel != "" && strings.TrimSpace(f.ID) != "" {
					children = append(children, folderNode{id: f.ID, rel: bestChildRel})
				}
				continue
			}

			var bestParentRel string
			foundValid := false
			for _, pr := range matchedRels {
				candFull := normalizeUnicodePath(joinRelPath(pr, f.Name))
				if matchesExcludeLower(candFull, excludeKWs) {
					continue
				}
				if !foundValid || pr < bestParentRel {
					bestParentRel = pr
					foundValid = true
				}
			}
			if !foundValid {
				continue
			}
			if _, exists := filesByDir[bestParentRel]; !exists {
				dirOrder = append(dirOrder, bestParentRel)
			}
			filesByDir[bestParentRel] = append(filesByDir[bestParentRel], f)
		}
		if strings.TrimSpace(resp.NextPageToken) == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	// 所有分页全部成功后按目录顺序成批产出（确保单批失败拆单回退时零重复产出，且目录内文件连续到达下游分片池）
	for _, relDir := range dirOrder {
		if err := visitDirBatch(relDir, filesByDir[relDir]); err != nil {
			return children, err
		}
	}
	return children, nil
}

type folderMeta struct {
	id      string
	name    string
	parents []string
}

type changeWalker struct {
	p                *Provider
	rootID           string
	folders          map[string]folderMeta
	persistedFolders map[string]string // 预加载自 gdrive_folders，且已剔除本窗口脏目录子树
	excludeKWs       []string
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

// getFolder 查询单个文件夹元数据：
// - 404 (notFound) 视为确实不存在返回 (zero, false, nil)；
// - 403 (permissionDenied / 限流) 与其他错误必须返回 error，严禁静默当成「移出子树误删」(修复 H2)。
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
		if errors.As(err, &ae) && ae.StatusCode == http.StatusNotFound {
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

// resolveInSubtree 向上递归解析全部父链（含中间文件夹多父分支，按分支独立防环），
// 优先命中预加载且未脏化的 persistedFolders 省去 files.get；
// 过滤命中排除关键词的路径后，选取 NFC 规范化字典序最小合法路径。
func (w *changeWalker) resolveInSubtree(ctx context.Context, f driveFile, isFolder bool) (bool, string, error) {
	if isFolder && f.ID == w.rootID {
		return true, "", nil
	}
	if len(f.Parents) == 0 {
		return false, "", nil
	}

	selfName := normalizeUnicodePath(f.Name)
	var candidates []string
	for _, startParent := range f.Parents {
		dirs, err := w.resolveParentChains(ctx, startParent)
		if err != nil {
			// 任一父链出现 403/网络错误或解析超限均 fail-closed 返回错误，严禁丢弃错误或误判移出子树
			return false, "", err
		}
		for _, relDir := range dirs {
			normDir := normalizeUnicodePath(relDir)
			fullRel := normDir
			if selfName != "" {
				fullRel = normalizeUnicodePath(joinRelPath(normDir, selfName))
			}
			if matchesExcludeLower(fullRel, w.excludeKWs) {
				continue
			}
			candidates = append(candidates, normDir)
		}
	}
	if len(candidates) > 0 {
		sort.Strings(candidates)
		return true, candidates[0], nil
	}
	return false, "", nil
}

func reverseJoinSlash(revNames []string) string {
	n := len(revNames)
	if n == 0 {
		return ""
	}
	parts := make([]string, n)
	for i := range n {
		parts[i] = revNames[n-1-i]
	}
	return strings.Join(parts, "/")
}

func (w *changeWalker) resolveParentChains(ctx context.Context, startParent string) ([]string, error) {
	const (
		maxDepth   = 128
		maxVisits  = 2048
		maxResults = 64
	)
	visitedInBranch := make(map[string]bool)
	var results []string
	var firstErr error
	truncated := false
	visits := 0

	var dfs func(cur string, revNames []string, depth int)
	dfs = func(cur string, revNames []string, depth int) {
		if cur == "" {
			return
		}
		if depth > maxDepth || len(results) >= maxResults || visits >= maxVisits {
			truncated = true
			return
		}
		if ctx.Err() != nil {
			if firstErr == nil {
				firstErr = ctx.Err()
			}
			return
		}
		if cur == w.rootID {
			results = append(results, reverseJoinSlash(revNames))
			return
		}
		// 优先命中本地预加载且本窗口未被改动的目录映射（0 次 files.get）
		if persistedRel, ok := w.persistedFolders[cur]; ok {
			tail := reverseJoinSlash(revNames)
			if tail == "" {
				results = append(results, persistedRel)
			} else {
				results = append(results, joinRelPath(persistedRel, tail))
			}
			return
		}
		if visitedInBranch[cur] {
			return
		}
		visits++
		meta, ok, err := w.getFolder(ctx, cur)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			return
		}
		if !ok || !isSafeDriveName(meta.name) || len(meta.parents) == 0 {
			return
		}
		visitedInBranch[cur] = true
		nextNames := append(revNames[:len(revNames):len(revNames)], meta.name)
		for _, pid := range meta.parents {
			dfs(pid, nextNames, depth+1)
			if firstErr != nil || truncated {
				break
			}
		}
		delete(visitedInBranch, cur)
	}

	dfs(startParent, nil, 0)
	if firstErr != nil {
		return nil, firstErr
	}
	if truncated {
		return nil, fmt.Errorf("父链解析触发安全上限（depth=%d/visits=%d/results=%d），已按 fail-closed 拦截以防误删", maxDepth, visits, len(results))
	}
	return results, nil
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
	metaExts := buildExtSet(task.ActiveCompanionExtensions(), nil)
	excludeKWs := buildLowerKeywords(task.ExcludeKeywords)

	pageToken := initialToken
	nextToken := ""
	var scanned int64
	var listErrors int64

	finalize := func() {
		summary.ScannedEntries = scanned
		summary.ListErrors = listErrors
		summary.NextChangeToken = nextToken
	}

	// 1. 拉取变更页并按 fileID 合并；超 50 页或 5 万条时中止堆积并无缝回退快速全量扫描（保旧 initialToken 不动直到全量闭环成功）
	latestByID := make(map[string]changeItem)
	var idOrder []string
	pagesRead := 0
	rawChanges := 0
	for {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		pagesRead++
		if pagesRead > maxIncrementalPages || rawChanges > maxIncrementalChanges {
			if p.log != nil {
				p.log.Log("WARN", "GDrive 增量变更窗口过大，自动切换快速全量扫描以控制内存与加速同步", map[string]any{
					"task":    task.Name,
					"pages":   pagesRead - 1,
					"changes": rawChanges,
				})
			}
			// 释放增量缓冲并执行带新 fullScanStartToken 的快速全量闭环（持久化旧 token 在全量成功前不变）
			latestByID = nil
			idOrder = nil
			return p.scanFull(ctx, task, res, emit)
		}
		params := url.Values{
			"pageToken":                 {pageToken},
			"pageSize":                  {"1000"},
			"fields":                    {"nextPageToken,newStartPageToken,changes(fileId,removed,changeType,file(id,name,mimeType,parents,size,modifiedTime,trashed,shortcutDetails))"},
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
		rawChanges += len(resp.Changes)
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

	// 2. 预加载本地 gdrive_folders 并精准剔除本窗口变更文件夹及其旧子树前缀（防止陈旧父路径污染）
	persisted := make(map[string]string)
	allPersistedFolders := make(map[string]string)
	if p.store != nil {
		loaded, lErr := p.store.LoadAllGDriveFolders(ctx, task.ID)
		if lErr != nil {
			listErrors++
			finalize()
			return summary, fmt.Errorf("加载 GDrive 文件夹索引失败: %w", lErr)
		}
		for k, v := range loaded {
			persisted[k] = v
			allPersistedFolders[k] = v
		}
	}
	var dirtyPrefixes []string
	for _, fid := range idOrder {
		if oldRel, ok := persisted[fid]; ok {
			delete(persisted, fid)
			if oldRel != "" {
				dirtyPrefixes = append(dirtyPrefixes, oldRel+"/")
			}
		}
	}
	if len(dirtyPrefixes) > 0 {
		for fid, rel := range persisted {
			for _, pref := range dirtyPrefixes {
				if strings.HasPrefix(rel, pref) {
					delete(persisted, fid)
					break
				}
			}
		}
	}

	walker := &changeWalker{
		p:                p,
		rootID:           res.FolderID,
		folders:          make(map[string]folderMeta),
		persistedFolders: persisted,
		excludeKWs:       excludeKWs,
	}
	for _, fid := range idOrder {
		ch := latestByID[fid]
		if !ch.Removed && ch.File != nil && !ch.File.Trashed && ch.File.MimeType == folderMimeType && isSafeDriveName(ch.File.Name) {
			walker.cacheFolder(*ch.File)
		}
	}

	pendingDeletes := make(map[string]source.Entry)
	pendingUpserts := make(map[string]source.Entry)
	collidedUpsertSrc := make(map[string]bool)
	pairedMoveDelete := make(map[string]string) // newUpsertSrcPath -> oldDeleteSrcPath（冲突时撤销旧删除，修复 H4）
	var upsertOrder []string
	var folderDeletes []folderSubtreeDelete
	folderDeletedIDs := make(map[string]bool)
	folderUpserts := make(map[string]string)
	folderLowerOwner := make(map[string]string)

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
		if prev, exists := pendingUpserts[e.SrcPath]; exists {
			if prev.FileID != "" && e.FileID != "" && prev.FileID != e.FileID {
				// 同 SrcPath 不同 FileID 合并前即拦截（修复 H3）
				collidedUpsertSrc[e.SrcPath] = true
				recordWarn(e.FileID, fmt.Errorf("检测到同批次同路径不同 FileID 碰撞: %s (%s vs %s)", e.SrcPath, prev.FileID, e.FileID))
				return
			}
			pendingUpserts[e.SrcPath] = e
			return
		}
		upsertOrder = append(upsertOrder, e.SrcPath)
		pendingUpserts[e.SrcPath] = e
	}

	var activeFolders []activeFolderChange
	var fileIDs []string

	// 3. 分类处理文件夹删除/移出/排除，收集子树内有效文件夹变化
	for _, fid := range idOrder {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		ch := latestByID[fid]
		if ch.Removed || ch.File == nil || ch.File.Trashed {
			if p.store != nil {
				oldRel, isTrackedFolder, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
				if err != nil {
					recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
					continue
				}
				if isTrackedFolder && oldRel != "" {
					if err := p.collectFolderPrefixDeletes(ctx, task, fid, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
					folderDeletedIDs[fid] = true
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
			if f.MimeType == folderMimeType {
				if p.store != nil {
					oldRel, found, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
					if err != nil {
						recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
						continue
					}
					if found && oldRel != "" {
						if err := p.collectFolderPrefixDeletes(ctx, task, fid, oldRel, recordDelete); err != nil {
							recordWarn(fid, err)
							continue
						}
						folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
						folderDeletedIDs[fid] = true
					}
				}
				continue
			}
			fileIDs = append(fileIDs, fid)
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
					if err := p.collectFolderPrefixDeletes(ctx, task, fid, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
					folderDeletedIDs[fid] = true
				}
			}
			continue
		}
		if f.ID == res.FolderID {
			continue
		}
		newRel := normalizeUnicodePath(joinRelPath(relDir, f.Name))
		if matchesExcludeLower(newRel, excludeKWs) {
			if p.store != nil {
				oldRel, found, err := p.store.GetGDriveFolder(ctx, task.ID, fid)
				if err != nil {
					recordWarn(fid, fmt.Errorf("查询文件夹索引失败: %w", err))
					continue
				}
				if found && oldRel != "" {
					if err := p.collectFolderPrefixDeletes(ctx, task, fid, oldRel, recordDelete); err != nil {
						recordWarn(fid, err)
						continue
					}
					folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: fid, relPrefix: oldRel})
					folderDeletedIDs[fid] = true
				}
			}
			continue
		}
		activeFolders = append(activeFolders, activeFolderChange{file: f, newRel: newRel})
	}

	// 初始化未删除存量文件夹的 Unicode NFC 大小写归属表：
	// 若存量 gdrive_folders 已存在不同 folder_id 映射到同一规范路径，立即计入 ListErrors 执行 fail-closed（修复 B2）
	persistedIDs := make([]string, 0, len(allPersistedFolders))
	for fid := range allPersistedFolders {
		persistedIDs = append(persistedIDs, fid)
	}
	sort.Strings(persistedIDs)
	activeFolderIDSet := make(map[string]bool, len(activeFolders))
	for _, af := range activeFolders {
		activeFolderIDSet[af.file.ID] = true
	}
	seenPersistedLower := make(map[string]string, len(persistedIDs))
	for _, fid := range persistedIDs {
		rel := allPersistedFolders[fid]
		if folderDeletedIDs[fid] || rel == "" {
			continue
		}
		low := store.NormalizePathKey(rel)
		if prev, exists := seenPersistedLower[low]; exists && prev != fid {
			recordWarn(fid, fmt.Errorf("检测到存量同名目录归属歧义: %s (%s vs %s)", rel, prev, fid))
			continue
		}
		seenPersistedLower[low] = fid
	}
	// 仅由未删除且未准备改名的存量目录初始化占位表，保证同路径另一存活兄弟目录不会被误移出占位表
	for _, fid := range persistedIDs {
		rel := allPersistedFolders[fid]
		if folderDeletedIDs[fid] || activeFolderIDSet[fid] || rel == "" {
			continue
		}
		low := store.NormalizePathKey(rel)
		if _, exists := folderLowerOwner[low]; !exists {
			folderLowerOwner[low] = fid
		}
	}

	// 4. 按路径由浅到深枚举改名/移入文件夹子树，并在登记任何旧子树删除前完成整组目标与目录碰撞预检（修复 B2/B3/H4）
	dstRoot := config.CleanPosixPath(task.Dst)
	checkEntryAgainstDB := func(u source.Entry, plannedDeletes map[string]struct{}) error {
		if u.IsMetadata || p.store == nil || dstRoot == "" {
			return nil
		}
		stemRel := strings.TrimSuffix(u.RelPath, path.Ext(u.RelPath))
		targetStrm := config.CleanPosixPath(strings.TrimRight(dstRoot, "/") + "/" + stemRel + ".strm")
		others, lErr := p.store.ListFilesByStrmPathCI(ctx, task.ID, targetStrm)
		if lErr != nil {
			return fmt.Errorf("查询存量目标 STRM 碰撞失败: %w", lErr)
		}
		for _, o := range others {
			sameIdentity := (u.FileID != "" && o.FileID != "" && o.FileID == u.FileID) || (o.FileID == "" && o.SrcPath == u.SrcPath)
			if sameIdentity {
				continue
			}
			if _, willDelete := pendingDeletes[o.SrcPath]; willDelete {
				continue
			}
			if _, willDelete := plannedDeletes[o.SrcPath]; willDelete {
				continue
			}
			return fmt.Errorf("检测到与存量索引的目标 STRM 碰撞: %s (fid=%s) vs %s (fid=%s, strm=%s)", u.SrcPath, u.FileID, o.SrcPath, o.FileID, targetStrm)
		}
		return nil
	}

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
		lowNew := store.NormalizePathKey(af.newRel)
		if ownerID, dup := folderLowerOwner[lowNew]; dup && ownerID != af.file.ID {
			recordWarn(af.file.ID, fmt.Errorf("检测到同名目录路径碰撞: %s (已有归属 %s)", af.newRel, ownerID))
			continue
		}
		if found && oldRel == af.newRel {
			folderLowerOwner[lowNew] = af.file.ID
			folderUpserts[af.file.ID] = af.newRel
			continue
		}
		// 1) 先完整枚举新子树（使用副本 visited 以便碰撞失败时不污染外层枚举状态）
		var subEntries []source.Entry
		var subFolders map[string]string
		localVisited := make(map[string]bool, len(enumeratedFolders))
		for k, v := range enumeratedFolders {
			localVisited[k] = v
		}
		if !localVisited[af.file.ID] {
			var subErr error
			subEntries, subFolders, subErr = p.enumerateSubtree(ctx, res.DriveID, folderNode{id: af.file.ID, rel: af.newRel}, task, videoExts, metaExts, excludeKWs, localVisited)
			if subErr != nil {
				if ctx.Err() != nil {
					finalize()
					return summary, ctx.Err()
				}
				recordWarn(af.file.ID, fmt.Errorf("枚举变更文件夹子树失败: %w", subErr))
				continue
			}
		}
		// 2) 若改名，先只读收集待删旧前缀并核验无同名目录歧义（尚未写入 pendingDeletes）
		plannedDels := make(map[string]source.Entry)
		plannedDelSet := make(map[string]struct{})
		if found && oldRel != "" && oldRel != af.newRel {
			if err := p.collectFolderPrefixDeletes(ctx, task, af.file.ID, oldRel, func(srcPath, fid string) {
				plannedDels[srcPath] = source.Entry{Kind: source.KindDelete, SrcPath: srcPath, FileID: fid}
				plannedDelSet[srcPath] = struct{}{}
			}); err != nil {
				recordWarn(af.file.ID, err)
				continue
			}
		}
		// 3) 整组目标碰撞预检：新子树任意文件与存量/同批碰撞时，整个目录改名中止，绝不发出旧子树删除（修复 H4）
		subCollOwner := make(map[string]string, len(subEntries))
		var precheckErr error
		for _, subID := range subFolders {
			_ = subID
		}
		for sfid, srel := range subFolders {
			lowSub := store.NormalizePathKey(srel)
			if ownerID, dup := folderLowerOwner[lowSub]; dup && ownerID != sfid {
				precheckErr = fmt.Errorf("子目录路径碰撞: %s (已有归属 %s)", srel, ownerID)
				break
			}
		}
		if precheckErr == nil {
			for _, se := range subEntries {
				ck := canonicalCollisionKey(se)
				if ownerID, dup := subCollOwner[ck]; dup && ownerID != se.FileID {
					precheckErr = fmt.Errorf("新子树内部目标碰撞: %s (%s vs %s)", se.RelPath, ownerID, se.FileID)
					break
				}
				if prev, exists := pendingUpserts[se.SrcPath]; exists && prev.FileID != "" && se.FileID != "" && prev.FileID != se.FileID {
					precheckErr = fmt.Errorf("新子树与同批目标路径碰撞: %s (%s vs %s)", se.SrcPath, prev.FileID, se.FileID)
					break
				}
				if err := checkEntryAgainstDB(se, plannedDelSet); err != nil {
					precheckErr = err
					break
				}
				subCollOwner[ck] = se.FileID
			}
		}
		if precheckErr != nil {
			recordWarn(af.file.ID, fmt.Errorf("目录改名目标碰撞预检未通过，已保留旧子树不删除: %w", precheckErr))
			continue
		}

		// 4) 预检全部通过，统一登记该目录改名的旧删与新更
		for k, v := range localVisited {
			enumeratedFolders[k] = v
		}
		for sp, de := range plannedDels {
			recordDelete(sp, de.FileID)
		}
		if found && oldRel != "" && oldRel != af.newRel {
			folderDeletes = append(folderDeletes, folderSubtreeDelete{folderID: af.file.ID, relPrefix: oldRel})
		}
		folderLowerOwner[lowNew] = af.file.ID
		folderUpserts[af.file.ID] = af.newRel
		for subID, subRel := range subFolders {
			folderLowerOwner[store.NormalizePathKey(subRel)] = subID
			folderUpserts[subID] = subRel
		}
		for _, entry := range subEntries {
			recordUpsert(entry)
		}
	}

	// 5. 处理所有文件级最终变更（记录单文件移动的配对删除，碰撞预检失败时一并撤销）
	for _, fid := range fileIDs {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		ch := latestByID[fid]
		var movedFrom string
		if err := p.collectFileChange(ctx, task, walker, ch, videoExts, metaExts, excludeKWs,
			func(srcPath, delFID string) {
				movedFrom = srcPath
				recordDelete(srcPath, delFID)
			},
			func(u source.Entry) {
				if movedFrom != "" && movedFrom != u.SrcPath {
					pairedMoveDelete[u.SrcPath] = movedFrom
				}
				recordUpsert(u)
			},
		); err != nil {
			if ctx.Err() != nil {
				finalize()
				return summary, ctx.Err()
			}
			recordWarn(fid, err)
		}
	}

	// 6. 发出任何删除/更新之前先完成全批次目标碰撞与大小写不敏感存量预检（修复 H3/H4）
	incrCollOwner := make(map[string]string, len(upsertOrder))
	var validUpserts []source.Entry
	for _, pth := range upsertOrder {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		u := pendingUpserts[pth]
		cancelMoveDelete := func() {
			if oldDel, isMove := pairedMoveDelete[u.SrcPath]; isMove {
				delete(pendingDeletes, oldDel)
			}
		}
		if collidedUpsertSrc[u.SrcPath] {
			cancelMoveDelete()
			continue
		}
		collKey := canonicalCollisionKey(u)
		if ownerID, dup := incrCollOwner[collKey]; dup && ownerID != u.FileID {
			recordWarn(u.FileID, fmt.Errorf("检测到同批次目标 STRM/伴生路径碰撞: %s (已有归属 %s)", u.RelPath, ownerID))
			cancelMoveDelete()
			continue
		}
		if err := checkEntryAgainstDB(u, nil); err != nil {
			recordWarn(u.FileID, err)
			cancelMoveDelete()
			continue
		}
		incrCollOwner[collKey] = u.FileID
		validUpserts = append(validUpserts, u)
	}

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
	for _, u := range validUpserts {
		if err := ctx.Err(); err != nil {
			finalize()
			return summary, err
		}
		if err := emit(u); err != nil {
			finalize()
			return summary, err
		}
		scanned++
	}

	// 7. 仅当全部变更均无列举与 emit 错误且非演练时持久化文件夹映射更新（延迟提交模式下挂至 summary.CommitFolders）
	if p.store != nil && !source.IsDryRun(ctx) && listErrors == 0 && (len(folderDeletes) > 0 || len(folderUpserts) > 0) {
		fDeletes := append([]folderSubtreeDelete(nil), folderDeletes...)
		fUpserts := make(map[string]string, len(folderUpserts))
		for k, v := range folderUpserts {
			fUpserts[k] = v
		}
		commitFn := func(commitCtx context.Context) error {
			for _, fd := range fDeletes {
				if err := p.store.DeleteGDriveFolderSubtree(commitCtx, task.ID, fd.folderID, fd.relPrefix); err != nil {
					return fmt.Errorf("删除文件夹子树映射失败 (%s): %w", fd.folderID, err)
				}
			}
			if len(fUpserts) > 0 {
				if err := p.store.UpsertGDriveFolders(commitCtx, task.ID, fUpserts); err != nil {
					return fmt.Errorf("更新文件夹映射失败: %w", err)
				}
			}
			return nil
		}
		if source.IsDeferredFolderCommit(ctx) {
			summary.CommitFolders = commitFn
		} else if err := commitFn(ctx); err != nil {
			recordWarn(res.FolderID, err)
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
	folderID string,
	oldRel string,
	recordDelete func(srcPath, fileID string),
) error {
	if p.store == nil || strings.TrimSpace(oldRel) == "" {
		return nil
	}
	// 先核验 gdrive_folders 中不存在其他 folder_id 共享同一大小写不敏感路径，杜绝同名兄弟目录越权前缀误删（修复 B2）
	ambig, aErr := p.store.HasAmbiguousGDriveFolderPath(ctx, task.ID, folderID, oldRel)
	if aErr != nil {
		return fmt.Errorf("校验目录路径归属歧义失败: %w", aErr)
	}
	if ambig {
		return fmt.Errorf("检测到同名目录归属歧义 (%s)，已中止前缀删除以防误删兄弟目录", oldRel)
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

// enumerateSubtree 使用动态 OR 批量并发 BFS 枚举改名/移入文件夹子树（取代旧单线程串行 BFS）。
func (p *Provider) enumerateSubtree(
	ctx context.Context,
	driveID string,
	root folderNode,
	task *config.TaskConfig,
	videoExts, metaExts map[string]bool,
	excludeKWs []string,
	visited map[string]bool,
) ([]source.Entry, map[string]string, error) {
	cfg := p.configSnapshot()
	workers := cfg.ParallelWorkers
	if workers <= 0 {
		workers = 2
	}
	if workers > config.MaxGDriveWorkers {
		workers = config.MaxGDriveWorkers
	}

	var mu sync.Mutex
	var entries []source.Entry
	var subErrors atomic.Int64

	folders, err := p.runDynamicORBatchBFS(ctx, driveID, root, workers, task.Name, excludeKWs, &subErrors, func(relDir string, files []driveFile) error {
		var batchEntries []source.Entry
		for _, f := range files {
			if entry, ok := buildDriveEntryNormalized(task, f, relDir, videoExts, metaExts); ok {
				batchEntries = append(batchEntries, entry)
			}
		}
		if len(batchEntries) > 0 {
			mu.Lock()
			entries = append(entries, batchEntries...)
			mu.Unlock()
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	if subErrors.Load() > 0 {
		return nil, nil, fmt.Errorf("子树 %s 枚举发生 %d 次目录列举错误", root.rel, subErrors.Load())
	}
	if root.rel == "" {
		delete(folders, root.id)
	}
	visited[root.id] = true
	for fid := range folders {
		visited[fid] = true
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
	excludeKWs []string,
	recordDelete func(srcPath, fileID string),
	recordUpsert func(source.Entry),
) error {
	fileID := changeFileID(ch)
	if fileID == "" {
		return nil
	}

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
	if !isSafeDriveName(f.Name) || isShortcut(f) {
		if p.store != nil {
			rec, err := p.store.GetFileByID(ctx, task.ID, fileID)
			if err != nil {
				return fmt.Errorf("查询本地索引失败: %w", err)
			}
			if rec != nil {
				recordDelete(rec.SrcPath, rec.FileID)
			}
		}
		return nil
	}

	inSubtree, relDir, err := walker.resolveInSubtree(ctx, f, false)
	if err != nil {
		return err
	}
	if !inSubtree || matchesExcludeLower(relDir, excludeKWs) {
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

	entry, ok := buildDriveEntryNormalized(task, f, relDir, videoExts, metaExts)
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

func buildDriveEntryNormalized(task *config.TaskConfig, f driveFile, relDir string, videoExts, metaExts map[string]bool) (source.Entry, bool) {
	if isShortcut(f) || !isSafeDriveName(f.Name) {
		return source.Entry{}, false
	}
	rel := normalizeUnicodePath(joinRelPath(relDir, f.Name))
	ext := strings.ToLower(path.Ext(f.Name))
	if ext == "" || ext == ".strm" {
		return source.Entry{}, false
	}
	isVideo := videoExts[ext]
	isMeta := !isVideo && task.HasCompanionSync() && metaExts[ext]
	if isMeta && len(task.MetadataBlacklist) > 0 {
		lowerName := strings.ToLower(f.Name)
		for _, kw := range task.MetadataBlacklist {
			k := strings.ToLower(strings.TrimSpace(kw))
			if k != "" && strings.Contains(lowerName, k) {
				isMeta = false
				break
			}
		}
	}
	if !isVideo && !isMeta {
		return source.Entry{}, false
	}
	size := parseDriveSize(f.Size)
	if isVideo {
		if minBytes := task.MinFileSizeBytes(); minBytes > 0 && size > 0 && size < minBytes {
			return source.Entry{}, false
		}
	}
	return source.Entry{
		Kind:       source.KindUpsert,
		SrcPath:    config.CleanPosixPath(strings.TrimRight(task.Src, "/") + "/" + rel),
		RelPath:    rel,
		Size:       size,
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

func buildLowerKeywords(keywords []string) []string {
	if len(keywords) == 0 {
		return nil
	}
	out := make([]string, 0, len(keywords))
	for _, kw := range keywords {
		k := strings.ToLower(strings.TrimSpace(kw))
		if k != "" {
			out = append(out, k)
		}
	}
	return out
}

func matchesExcludeLower(rel string, lowerKeywords []string) bool {
	if len(lowerKeywords) == 0 {
		return false
	}
	lower := strings.ToLower(strings.ReplaceAll(rel, `\`, "/"))
	for _, k := range lowerKeywords {
		if strings.Contains(lower, k) {
			return true
		}
	}
	return false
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
