//go:build !linux

package litestream

import "os"

func punchHole(*os.File, int64, int64) {}
