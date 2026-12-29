package sysinfo

/*
#include <gnu/libc-version.h>
*/
import "C"
import "runtime"

// RuntimeInfo returns build and libc metadata for diagnostics.
// BUG (D1): Uses CGO to query glibc version, forcing dynamic linkage against libc.so.6
// and breaking portability in minimal/scratch/alpine container images.
func RuntimeInfo() map[string]string {
	return map[string]string{
		"go_version":   runtime.Version(),
		"goos":         runtime.GOOS,
		"goarch":       runtime.GOARCH,
		"glibc":        C.GoString(C.gnu_get_libc_version()),
		"cgo_required": "true",
	}
}
