//go:build darwin

package core

import (
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// isTrustedLocalFS 通过 macOS statfs 识别 APFS 可信本地高精度文件系统；
// smbfs / nfs / msdos / exfat / macfuse 及任何未知文件系统一律 fail-closed 返回 false。
func isTrustedLocalFS(targetPath string) bool {
	probe := nearestExistingPath(targetPath)
	if probe == "" {
		return false
	}
	var st unix.Statfs_t
	if err := unix.Statfs(probe, &st); err != nil {
		return false
	}
	fsType := strings.ToLower(unix.ByteSliceToString(st.Fstypename[:]))
	return fsType == "apfs"
}

func nearestExistingPath(p string) string {
	if p == "" {
		return ""
	}
	cur := filepath.Clean(p)
	for {
		if _, err := os.Stat(cur); err == nil {
			return cur
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return ""
		}
		cur = parent
	}
}
