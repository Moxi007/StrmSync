package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
	"github.com/Moxi007/StrmSync/internal/core"
	"github.com/Moxi007/StrmSync/internal/store"
)

// HandleAction 处理工作流节点 (/workflow/*)、MCP 工具 (/mcp/*) 与常规 JSON 动作。
func (p *Plugin) HandleAction(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	if req == nil {
		return pluginsdk.Fail("空请求")
	}
	switch strings.TrimRight(req.Action, "/") {
	case "/workflow/run_scan":
		return p.handleWorkflowRunScan(ctx, req)
	case "/mcp/status":
		return p.handleMCPStatus(ctx)
	case "/mcp/run_scan":
		return p.handleMCPRunScan(ctx, req)
	case "/ping", "/status":
		return p.handleMCPStatus(ctx)
	default:
		return pluginsdk.Fail("未知插件动作: " + req.Action)
	}
}

func (p *Plugin) handleWorkflowRunScan(ctx context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var envelope struct {
		Params struct {
			TaskID      string `json:"task_id"`
			DryRun      bool   `json:"dry_run"`
			RewriteOnly bool   `json:"rewrite_only"`
		} `json:"params"`
		TaskID      string `json:"task_id"`
		DryRun      bool   `json:"dry_run"`
		RewriteOnly bool   `json:"rewrite_only"`
	}
	_ = req.DecodeJSON(&envelope)

	taskID := strings.TrimSpace(envelope.Params.TaskID)
	if taskID == "" {
		taskID = strings.TrimSpace(envelope.TaskID)
	}
	dryRun := envelope.Params.DryRun || envelope.DryRun
	rewriteOnly := envelope.Params.RewriteOnly || envelope.RewriteOnly

	mgr := p.getManager()
	if mgr == nil {
		return pluginsdk.Fail("StrmSync 引擎未就绪")
	}

	opts := core.RunOptions{
		Trigger:     "workflow",
		DryRun:      dryRun,
		RewriteOnly: rewriteOnly,
	}

	if taskID != "" {
		hist, err := mgr.RunTaskSync(ctx, taskID, opts)
		if err != nil {
			return pluginsdk.Fail("执行 STRM 扫描失败: "+err.Error(), hist)
		}
		return pluginsdk.OK(hist, "STRM 扫描完成")
	}

	cfg := p.getConfig()
	results := make([]*store.ScanHistory, 0, len(cfg.Tasks))
	for _, t := range cfg.Tasks {
		if !t.Enabled {
			continue
		}
		hist, err := mgr.RunTaskSync(ctx, t.ID, opts)
		if hist != nil {
			results = append(results, hist)
		}
		if err != nil && !errors.Is(err, core.ErrTaskRunning) {
			return pluginsdk.Fail("任务 "+t.Name+" 执行失败: "+err.Error(), map[string]any{"results": results})
		}
	}
	return pluginsdk.OK(map[string]any{"results": results}, "全部启用任务执行完成")
}

func (p *Plugin) handleMCPStatus(ctx context.Context) *pluginsdk.ActionResponse {
	cfg := p.getConfig()
	var stats *store.StoreStats
	if st := p.getStore(); st != nil {
		stats, _ = st.GetStats(ctx)
	}
	var active map[string]core.ProgressSnapshot
	if mgr := p.getManager(); mgr != nil {
		active = mgr.ActiveSnapshots()
	}
	var gd any
	if gp := p.getGDriveProvider(); gp != nil {
		gd = gp.AuthStatus()
	}
	tasks := make([]map[string]any, 0, len(cfg.Tasks))
	for _, t := range cfg.Tasks {
		var indexed int64
		if stats != nil {
			indexed = stats.TaskCounts[t.ID]
		}
		_, running := active[t.ID]
		tasks = append(tasks, map[string]any{
			"id":          t.ID,
			"name":        t.Name,
			"enabled":     t.Enabled,
			"source_type": t.SourceType,
			"src":         t.Src,
			"dst":         t.Dst,
			"schedule":    t.Schedule,
			"indexed":     indexed,
			"running":     running,
		})
	}
	return pluginsdk.OK(map[string]any{
		"enabled":     cfg.Enabled,
		"task_count":  len(cfg.Tasks),
		"tasks":       tasks,
		"active_runs": active,
		"stats":       stats,
		"gdrive":      gd,
	})
}

func (p *Plugin) handleMCPRunScan(_ context.Context, req *pluginsdk.ActionRequest) *pluginsdk.ActionResponse {
	var args struct {
		TaskID      string `json:"task_id"`
		DryRun      bool   `json:"dry_run"`
		RewriteOnly bool   `json:"rewrite_only"`
	}
	if len(req.Body) > 0 {
		_ = json.Unmarshal(req.Body, &args)
	}
	if strings.TrimSpace(args.TaskID) == "" {
		return pluginsdk.Fail("请指定 task_id（任务 ID 或名称）")
	}
	mgr := p.getManager()
	if mgr == nil {
		return pluginsdk.Fail("StrmSync 引擎未就绪")
	}
	snap, err := mgr.StartTaskAsync(args.TaskID, core.RunOptions{
		Trigger:     "mcp",
		DryRun:      args.DryRun,
		RewriteOnly: args.RewriteOnly,
	})
	if err != nil {
		return pluginsdk.Fail(err.Error())
	}
	return pluginsdk.OK(snap, "已触发后台 STRM 扫描任务")
}
