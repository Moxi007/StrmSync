//go:build unix

package store

import (
	"os"
	"syscall"
)

const supportsCrossProcessFlock = true

func tryFlockExclusive(f *os.File) bool {
	if f == nil {
		return false
	}
	return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) == nil
}

func lockOwnedFile(f *os.File) bool {
	return tryFlockExclusive(f)
}

func tryClaimStaleLock(f *os.File) bool {
	return tryFlockExclusive(f)
}

func funlock(f *os.File) {
	if f == nil {
		return
	}
	_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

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
