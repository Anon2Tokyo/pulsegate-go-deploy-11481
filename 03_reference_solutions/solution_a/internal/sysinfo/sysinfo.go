package sysinfo

import "runtime"

// RuntimeInfo returns portable Go runtime metadata without CGO or glibc linkage (D1 fix).
func RuntimeInfo() map[string]string {
	return map[string]string{
		"go_version":   runtime.Version(),
		"goos":         runtime.GOOS,
		"goarch":       runtime.GOARCH,
		"cgo_required": "false",
	}
}
