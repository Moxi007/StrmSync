//go:build linux

package core

import (
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

const (
	fsMagicExt4  = 0xef53
	fsMagicXFS   = 0x58465342
	fsMagicBtrfs = 0x9123683e
	fsMagicZFS   = 0x2fc12fc1
	fsMagicTmpfs = 0x01021994
)

// isTrustedLocalFS 通过 Linux statfs 校验目标路径所在挂载点是否属于可信本地高精度 POSIX 文件系统。
// FUSE / SMB / CIFS / NFS / FAT / exFAT 及任何未知文件系统一律 fail-closed 返回 false。
func isTrustedLocalFS(targetPath string) bool {
	probe := nearestExistingPath(targetPath)
	if probe == "" {
		return false
	}
	var st unix.Statfs_t
	if err := unix.Statfs(probe, &st); err != nil {
		return false
	}
	switch uint64(st.Type) {
	case fsMagicExt4, fsMagicXFS, fsMagicBtrfs, fsMagicZFS, fsMagicTmpfs:
		return true
	default:
		return false
	}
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
