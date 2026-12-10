//go:build !windows

package diskguard

import (
	"golang.org/x/sys/unix"
)

func usageBytes(path string) (freeBytes uint64, totalBytes uint64, err error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	return uint64(st.Bavail) * uint64(st.Bsize), uint64(st.Blocks) * uint64(st.Bsize), nil
}
