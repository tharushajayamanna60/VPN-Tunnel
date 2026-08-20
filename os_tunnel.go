package main

import (
	"errors"
	"fmt"
	"runtime"
)

var ErrOSTunnelUnavailable = errors.New("OS tunnel is unavailable: Windows requires a virtual network adapter kernel driver")

// CreateOSTunnel makes the platform boundary explicit. A Windows user-mode
// Go process cannot create a system-visible virtual NIC using only the
// standard library. Windows requires a kernel-mode network adapter driver;
// the pure-Go tunnel remains available for application-level framed traffic.
func CreateOSTunnel() error {
	if runtime.GOOS == "windows" {
		return ErrOSTunnelUnavailable
	}
	return errors.New("OS tunnel backend is not implemented for this platform")
}

func formatBytes(value uint64) string {
	const unit = 1024
	if value < unit {
		return fmt.Sprintf("%d B", value)
	}
	return fmt.Sprintf("%d KiB", value/unit)
}

func formatLatency(value int64) string {
	if value <= 0 {
		return "--"
	}
	return fmt.Sprintf("%d ms", value)
}