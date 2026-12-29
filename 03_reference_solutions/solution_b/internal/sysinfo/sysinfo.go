package sysinfo

import "runtime"

// RuntimeInfo provides pure-Go build metadata without CGO linkage (D1 fix, Solution B).
func RuntimeInfo() map[string]string {
	return map[string]string{
		"go_version":   runtime.Version(),
		"goos":         runtime.GOOS,
		"goarch":       runtime.GOARCH,
		"cgo_required": "false",
		"variant":      "static-cond-pool",
	}
}
