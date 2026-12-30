// registrygen 根据 manifest.yaml 与已打包的多平台归档生成去中心化插件源索引 registry.json。
package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/4Nest/moviepilot-neo-go/pkg/pluginsdk"
)

// platformSuffixes 与 release 工作流构建矩阵中的归档命名后缀一一对应。
var platformSuffixes = map[string]string{
	"linux/amd64":  "linux-amd64",
	"linux/arm64":  "linux-arm64",
	"darwin/arm64": "darwin-arm64",
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "registrygen: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	manifestPath := flag.String("manifest", "manifest.yaml", "插件 manifest.yaml 路径")
	distDir := flag.String("dist", "dist", "平台归档所在目录")
	baseURL := flag.String("base-url", "", "归档下载基础 URL（如 GitHub Release 下载目录）")
	outPath := flag.String("out", "registry.json", "输出 registry.json 路径")
	updatedAt := flag.String("updated-at", "", "RFC3339 更新时间，缺省为当前 UTC 时间")
	flag.Parse()

	base := strings.TrimRight(strings.TrimSpace(*baseURL), "/")
	if base == "" {
		return fmt.Errorf("-base-url 不能为空")
	}

	manifest, err := pluginsdk.LoadManifestFile(*manifestPath)
	if err != nil {
		return err
	}

	rp := pluginsdk.RegistryPlugin{
		ID:             manifest.ID,
		Name:           manifest.Name,
		Version:        manifest.Version,
		APIVersion:     manifest.APIVersion,
		Runtime:        manifest.Runtime,
		Description:    manifest.Description,
		Author:         manifest.Author,
		AuthorURL:      manifest.AuthorURL,
		Icon:           manifest.Icon,
		Label:          manifest.Label,
		MinCoreVersion: manifest.MinCoreVersion,
		MaxCoreVersion: manifest.MaxCoreVersion,
		Permissions:    append([]string(nil), manifest.Permissions...),
		Hooks:          append([]string(nil), manifest.Hooks...),
		Requires:       manifest.Requires,
		Artifacts:      make(map[string]pluginsdk.RegistryArtifact, len(platformSuffixes)),
	}

	for platform, suffix := range platformSuffixes {
		name := fmt.Sprintf("%s-%s-%s.tar.gz", manifest.ID, manifest.Version, suffix)
		path := filepath.Join(*distDir, name)
		sum, size, err := fileSHA256(path)
		if err != nil {
			return err
		}
		rp.Artifacts[platform] = pluginsdk.RegistryArtifact{
			URL:    base + "/" + url.PathEscape(name),
			SHA256: sum,
			Size:   size,
		}
	}

	ts := strings.TrimSpace(*updatedAt)
	if ts == "" {
		ts = time.Now().UTC().Format(time.RFC3339)
	}

	idx := pluginsdk.RegistryIndex{
		SchemaVersion: pluginsdk.RegistrySchemaVersion,
		Name:          "StrmSync 插件源",
		Description:   "多源 STRM 同步 MoviePilot-Neo-Go 插件源",
		UpdatedAt:     ts,
		Plugins:       []pluginsdk.RegistryPlugin{rp},
	}
	raw, err := json.MarshalIndent(idx, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	if err := os.WriteFile(*outPath, raw, 0o644); err != nil {
		return err
	}
	return nil
}

func fileSHA256(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()

	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}
