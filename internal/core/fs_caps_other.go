//go:build !linux && !darwin

package core

// isTrustedLocalFS 在非 Linux/macOS 平台默认 fail-closed 返回 false，始终走保守回退读取校验。
func isTrustedLocalFS(string) bool {
	return false
}
