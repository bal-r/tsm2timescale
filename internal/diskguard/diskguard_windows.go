//go:build windows

package diskguard

import (
	"golang.org/x/sys/windows"
)

func usageBytes(path string) (freeBytes uint64, totalBytes uint64, err error) {
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	var freeAvail, totalNum, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(p, &freeAvail, &totalNum, &totalFree); err != nil {
		return 0, 0, err
	}
	return freeAvail, totalNum, nil
}
