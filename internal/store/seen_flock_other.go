//go:build !unix

package store

import "os"

// 非 Unix 平台未启用 flock 时，跨进程清理保守跳过（避免无法核验活跃实例时误删），仅允许单实例自身持有文件句柄。
const supportsCrossProcessFlock = false

func tryFlockExclusive(_ *os.File) bool {
	return false
}

func lockOwnedFile(f *os.File) bool {
	return f != nil
}

func tryClaimStaleLock(_ *os.File) bool {
	return false
}

func funlock(_ *os.File) {}

func sameFilePath(f *os.File, path string) bool {
	if f == nil {
		return false
	}
	fi1, err1 := f.Stat()
	if err1 != nil {
		return false
	}
	fi2, err2 := os.Stat(path)
	if err2 != nil {
		return false
	}
	return os.SameFile(fi1, fi2)
}
