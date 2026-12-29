package source

import (
	"context"
	"io"

	"github.com/Moxi007/StrmSync/internal/config"
)

// ChangeKind 标识一次增量或全量扫描中发现的条目类型。
type ChangeKind string

const (
	KindUpsert ChangeKind = "upsert" // 新增或修改（全量扫描全部产出此类型）
	KindDelete ChangeKind = "delete" // 明确删除或移出目标目录（仅增量扫描产出）
)

// Entry 表示数据源流式产出的单个媒体文件或伴生文件记录。
type Entry struct {
	Kind       ChangeKind
	SrcPath    string // 规范化的虚拟或本地完整源路径，如 /rclone/SharedDrive/Media/Movies/Foo.mkv
	RelPath    string // 相对于 task.Src 的 POSIX 相对路径，如 Movies/Foo.mkv
	Size       int64
	ModTime    int64  // Unix 秒
	FileID     string // GDrive FileID（本地模式为空）
	IsMetadata bool   // true 表示伴生元数据/字幕/封面文件，false 表示视频文件
}

// ScanSummary 汇总单次数据源遍历的元数据结果。
type ScanSummary struct {
	FullScan        bool   // true 表示本次为完整目录树扫描（允许执行全量缺席 GC）
	ScanMode        string // full | incremental
	DriveID         string // GDrive 共享盘 ID（个人盘为空）
	FolderID        string // GDrive 监控根文件夹 ID
	NextChangeToken string // GDrive 增量游标（仅 GDrive 模式有效）
	ScannedEntries      int64
	ListErrors          int64 // 目录列举或网络错误数（>0 时核心引擎自动熔断跳过 GC）
	DuplicateCollisions int64 // 远端同目录重名/同基名碰撞跳过数（已按确定性规则保留唯一胜出者，仅告警不阻断 GC 与游标）
	// CommitFolders 由数据源提供、核心引擎在双池/索引提交/GC 全部成功后才执行的目录映射提交回调（与 ChangeToken 共享同一成功屏障）。
	CommitFolders func(ctx context.Context) error
}

// Provider 定义统一的数据源流式扫描接口（LocalFS / GDrive 均实现此接口）。
type Provider interface {
	// Name 返回数据源类型标识（"local" | "gdrive"）。
	Name() string
	// Scan 以流式回调方式枚举文件，绝不把全量文件切片一次性装入内存。
	Scan(ctx context.Context, task *config.TaskConfig, emit func(Entry) error) (ScanSummary, error)
}

// MetadataDownloader 可选接口：由 GDrive 等远程数据源实现，用于流式下载伴生元数据文件。
type MetadataDownloader interface {
	DownloadFile(ctx context.Context, fileID string, w io.Writer) error
}

// MetadataEmitProvider 可选接口：标识数据源在 SyncMetadata=true 时已在单遍扫描中直接产出 IsMetadata=true 条目，
// 核心引擎可跳过冗余的目录二次 ReadDir。
type MetadataEmitProvider interface {
	EmitsMetadata() bool
}

// DirBatch 表示同一目录下的批量扫描条目（供支持目录级批量产出的 Provider 复用）。
type DirBatch struct {
	RelDir  string
	Entries []Entry
}

// BatchProvider 可选批量扫描接口（为后续 rclone RC / OpenList / CD2 直连 Provider 预留，不破坏现有 Provider 兼容）。
type BatchProvider interface {
	ScanBatches(ctx context.Context, task *config.TaskConfig, emit func(DirBatch) error) (ScanSummary, error)
}

type dryRunCtxKey struct{}
type deferredFolderCommitCtxKey struct{}

// WithDryRun 在扫描上下文中标记本次运行为演练模式（禁止数据源写入本地持久化状态）。
func WithDryRun(ctx context.Context, dryRun bool) context.Context {
	if !dryRun {
		return ctx
	}
	return context.WithValue(ctx, dryRunCtxKey{}, true)
}

// IsDryRun 判断当前扫描上下文是否处于演练模式。
func IsDryRun(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(dryRunCtxKey{}).(bool)
	return v
}

// WithDeferredFolderCommit 指示数据源延迟提交目录映射（挂到 ScanSummary.CommitFolders，由核心引擎在成功屏障后统一提交）。
func WithDeferredFolderCommit(ctx context.Context) context.Context {
	return context.WithValue(ctx, deferredFolderCommitCtxKey{}, true)
}

// IsDeferredFolderCommit 判断调用方是否要求延迟提交目录映射。
func IsDeferredFolderCommit(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(deferredFolderCommitCtxKey{}).(bool)
	return v
}
