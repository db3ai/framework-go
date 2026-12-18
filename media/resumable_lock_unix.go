//go:build darwin || dragonfly || freebsd || illumos || linux || netbsd || openbsd

package media

import (
	"errors"
	"os"
	"syscall"
)

// claimUploadFile takes an advisory claim that the operating system releases with the descriptor.
func claimUploadFile(file *os.File, wait bool) error {
	flags := syscall.LOCK_EX
	if !wait {
		flags |= syscall.LOCK_NB
	}
	for {
		err := syscall.Flock(int(file.Fd()), flags)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return ErrUploadConflict
		}
		return err
	}
}
