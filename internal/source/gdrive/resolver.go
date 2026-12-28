package gdrive

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/Moxi007/StrmSync/internal/config"
)

const resolverCacheTTL = 5 * time.Minute

// SharedDrive 描述一个 Google Drive 共享硬盘（个人盘 ID 为空、名称为 My Drive）。
type SharedDrive struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// ResolveResult 描述虚拟本地路径解析后的 Google Drive 目标位置。
type ResolveResult struct {
	DriveID    string `json:"drive_id"`
	DriveName  string `json:"drive_name"`
	FolderID   string `json:"folder_id"`
	FolderPath string `json:"folder_path"`
}

func (p *Provider) clearResolverCache() {
	p.cacheMu.Lock()
	p.clearResolverCacheLocked()
	p.cacheMu.Unlock()
}

func (p *Provider) clearResolverCacheLocked() {
	p.drivesCache = nil
	p.drivesCacheAt = time.Time{}
	p.folderCache = make(map[string]folderCacheEntry)
}

// ListSharedDrives 分页拉取全部共享硬盘，并在首位附带个人云盘 {ID:"", Name:"My Drive"}。
func (p *Provider) ListSharedDrives(ctx context.Context) ([]SharedDrive, error) {
	p.cacheMu.Lock()
	if p.drivesCache != nil && time.Since(p.drivesCacheAt) < resolverCacheTTL {
		cached := append([]SharedDrive(nil), p.drivesCache...)
		p.cacheMu.Unlock()
		return withPersonalDrive(cached), nil
	}
	p.cacheMu.Unlock()

	shared := make([]SharedDrive, 0)
	pageToken := ""
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		params := url.Values{
			"pageSize": {"100"},
			"fields":   {"nextPageToken,drives(id,name)"},
		}
		if pageToken != "" {
			params.Set("pageToken", pageToken)
		}
		var resp struct {
			NextPageToken string `json:"nextPageToken"`
			Drives        []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"drives"`
		}
		if err := p.apiGetJSON(ctx, "/drives", params, &resp); err != nil {
			return nil, fmt.Errorf("获取共享硬盘列表失败: %w", err)
		}
		for _, d := range resp.Drives {
			if strings.TrimSpace(d.ID) == "" {
				continue
			}
			shared = append(shared, SharedDrive{ID: d.ID, Name: d.Name})
		}
		if strings.TrimSpace(resp.NextPageToken) == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	p.cacheMu.Lock()
	p.drivesCache = append([]SharedDrive(nil), shared...)
	p.drivesCacheAt = time.Now()
	p.cacheMu.Unlock()
	return withPersonalDrive(shared), nil
}

func withPersonalDrive(shared []SharedDrive) []SharedDrive {
	out := make([]SharedDrive, 0, len(shared)+1)
	out = append(out, SharedDrive{ID: "", Name: "My Drive"})
	out = append(out, shared...)
	return out
}

// ResolveFolder 解析共享硬盘名称（或个人盘）与文件夹路径为具体的 DriveID / FolderID，带 TTL 缓存。
func (p *Provider) ResolveFolder(ctx context.Context, driveName, folderPath string) (*ResolveResult, error) {
	rawPath := strings.TrimSpace(folderPath)
	if rawPath == "" {
		rawPath = "/"
	}
	cleanPath := config.CleanPosixPath(rawPath)
	if cleanPath == "" {
		cleanPath = "/"
	}
	if !strings.HasPrefix(cleanPath, "/") {
		return nil, fmt.Errorf("folder_path 必须以 / 开头: %q", folderPath)
	}

	driveName = strings.TrimSpace(driveName)
	driveID := ""
	resolvedDriveName := "My Drive"
	if driveName != "" && !strings.EqualFold(driveName, "My Drive") {
		drives, err := p.ListSharedDrives(ctx)
		if err != nil {
			return nil, err
		}
		var exact, iexact []SharedDrive
		for _, d := range drives {
			if d.ID == "" {
				continue
			}
			if d.Name == driveName {
				exact = append(exact, d)
			}
			if strings.EqualFold(d.Name, driveName) {
				iexact = append(iexact, d)
			}
		}
		matches := exact
		if len(matches) == 0 {
			matches = iexact
		}
		switch {
		case len(matches) == 0:
			names := make([]string, 0, len(drives))
			for _, d := range drives {
				if d.Name != "" {
					names = append(names, d.Name)
				}
			}
			return nil, fmt.Errorf("未找到共享硬盘 %q（可用: %s）", driveName, strings.Join(names, ", "))
		case len(matches) > 1:
			return nil, fmt.Errorf("存在多个同名共享硬盘 %q，请在配置中改用唯一名称", driveName)
		default:
			driveID = matches[0].ID
			resolvedDriveName = matches[0].Name
		}
	}

	cacheKey := driveID + "\x00" + cleanPath
	now := time.Now()
	p.cacheMu.Lock()
	if ent, ok := p.folderCache[cacheKey]; ok && now.Before(ent.expires) {
		res := ent.result
		p.cacheMu.Unlock()
		return &res, nil
	}
	p.cacheMu.Unlock()

	rootID := "root"
	if driveID != "" {
		rootID = driveID
	}
	parentID := rootID
	if cleanPath != "/" {
		segments := strings.Split(strings.Trim(cleanPath, "/"), "/")
		pathAcc := ""
		for _, seg := range segments {
			if seg == "" {
				continue
			}
			pathAcc += "/" + seg
			stepKey := driveID + "\x00" + pathAcc

			p.cacheMu.Lock()
			ent, ok := p.folderCache[stepKey]
			valid := ok && now.Before(ent.expires) && ent.result.FolderID != ""
			p.cacheMu.Unlock()
			if valid {
				parentID = ent.result.FolderID
				continue
			}

			q := fmt.Sprintf(
				"name = '%s' and mimeType = '%s' and trashed = false and '%s' in parents",
				escapeDriveQuery(seg), folderMimeType, escapeDriveQuery(parentID),
			)
			params := url.Values{
				"q":                         {q},
				"fields":                    {"files(id,name)"},
				"pageSize":                  {"10"},
				"supportsAllDrives":         {"true"},
				"includeItemsFromAllDrives": {"true"},
			}
			if driveID != "" {
				params.Set("corpora", "drive")
				params.Set("driveId", driveID)
			}
			var resp struct {
				Files []struct {
					ID   string `json:"id"`
					Name string `json:"name"`
				} `json:"files"`
			}
			if err := p.apiGetJSON(ctx, "/files", params, &resp); err != nil {
				return nil, fmt.Errorf("解析 Google Drive 文件夹 %q 失败: %w", pathAcc, err)
			}
			if len(resp.Files) == 0 {
				return nil, fmt.Errorf("Google Drive 中未找到文件夹: %s (%s)", pathAcc, resolvedDriveName)
			}
			parentID = resp.Files[0].ID
			stepRes := ResolveResult{
				DriveID:    driveID,
				DriveName:  resolvedDriveName,
				FolderID:   parentID,
				FolderPath: pathAcc,
			}
			p.cacheMu.Lock()
			p.folderCache[stepKey] = folderCacheEntry{result: stepRes, expires: time.Now().Add(resolverCacheTTL)}
			p.cacheMu.Unlock()
		}
	}

	res := ResolveResult{
		DriveID:    driveID,
		DriveName:  resolvedDriveName,
		FolderID:   parentID,
		FolderPath: cleanPath,
	}
	p.cacheMu.Lock()
	p.folderCache[cacheKey] = folderCacheEntry{result: res, expires: time.Now().Add(resolverCacheTTL)}
	p.cacheMu.Unlock()
	return &res, nil
}

func escapeDriveQuery(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `'`, `\'`)
	return s
}
