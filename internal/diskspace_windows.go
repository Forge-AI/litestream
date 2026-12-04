//go:build windows

package internal

import "golang.org/x/sys/windows"

func DiskSpace(path string) (free, size uint64, err error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	if err := windows.GetDiskFreeSpaceEx(name, &free, &size, nil); err != nil {
		return 0, 0, err
	}
	return free, size, nil
}
