# StrmSync — MoviePilot-Neo-Go 多源 STRM 同步插件

**StrmSync** 是专为 [MoviePilot-Neo-Go](https://github.com/4Nest/moviepilot-neo-go) 设计的 `Plugin API v1` 原生二进制插件（`CGO_ENABLED=0`），专注于补齐原生 115 / 移动云盘之外的多源 STRM 场景——**本地挂载盘（rclone / CloudDrive2 / OpenList / SMB）**与 **Google Drive API（含共享硬盘与 Changes 增量同步）**，与 MP 原生 115 / 139 STRM 及 Neo-Warp 302 反代和平共存。

## 核心能力

- **多源流式扫描**：支持本地挂载盘与 Google Drive（共享硬盘 + 个人云盘），Changes API 增量同步 + 并发 BFS 全量扫描，严格流式分页控内存，适配宿主 512MB RSS 看门狗。
- **规范化原子写盘**：支持 `local`（本地/映射路径）与 `url`（`url_prefix` + RFC 3986 全量编码）模式；采用临时文件 + `os.Rename` 原子替换，内容未变时保留原 `mtime` 不触发媒体服重扫；支持一键按最新模板重写存量 STRM（免扫云端）与零副作用演练（Dry-Run）。
- **伴生元数据与字幕独立同步**：元数据（NFO / 海报 / 封面）与外挂字幕（`.srt`/`.ass`/`.sup` 等）独立开关、独立扩展名配置，全部数据源均支持各自按需选择复制（`copy`）或软链接（`symlink`），共享覆盖开关与关键词黑名单，并支持受索引保护的伴生软链安全 GC。
- **与原生 115/139 共存护栏**：
  - 自动读取宿主目录映射，强拦截与 MP 原生 STRM 目录的重叠/嵌套冲突；
  - 订阅 `transfer.complete` / `media.scraped` / `download.file_deleted` + `since_id` 游标补拉，自动跳过 `u115`/`u139` 记录，仅对挂载盘入库秒级联动；
  - 安全 GC 具备「扫描出错即熔断跳过」「连续未见阈值」「最大删除比例保护」以及「识别并硬保护 MP 原生 `/redirect/` STRM」四层防线。
- **深度复用宿主能力**：零自建认证、零独立日志系统、零自建 Cron 与 Emby 连接池——全部复用 MP 宿主鉴权、NeoLog v2、动态 Cron、媒体服局部刷新（覆盖 Emby / Jellyfin / Plex）、消息通知、工作流节点与 MCP 工具。

## 安装与启用

1. 在 MoviePilot-Neo-Go **插件设置 → 插件源** 中添加自定义插件源：
   `https://raw.githubusercontent.com/Moxi007/StrmSync/main/registry.json`
   保存并刷新插件目录后即可直接安装或升级（按平台自动选择构建产物并校验 `sha256`）。
2. 也可从 Releases 下载对应架构（如 `StrmSync-1.1.1-linux-amd64.tar.gz`）的插件包，在 **插件 → 本地上传安装**。
3. 在插件详情页确认授权清单，并在侧边栏编辑中开启 **STRM 同步** 入口。
4. 挂载说明：如使用 `local` 模式扫描挂载盘，请确保 MoviePilot 容器已挂载对应源目录与 STRM 输出目录（且输出目录勿与 MP 原生 115/139 STRM 目录重叠）。

## 本地开发与构建

```bash
# 构建前端（产出 iframe 与 Shadow DOM 双产物）
cd ui && pnpm install && pnpm run build && cd ..

# 静态检查与单测（Go 1.27+）
CGO_ENABLED=0 go vet ./...
CGO_ENABLED=0 go test -count=1 ./...

# 编译 linux/amd64 二进制
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o strmsync ./cmd/strmsync
```
