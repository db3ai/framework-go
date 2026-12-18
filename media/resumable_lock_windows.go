package media

import (
	"errors"
	"os"
	"runtime"
	"syscall"
	"unsafe"
)

var lockUploadFile = syscall.NewLazyDLL("kernel32.dll").NewProc("LockFileEx")

// claimUploadFile exclusively locks the spool's dedicated lock file until its handle closes.
func claimUploadFile(file *os.File, wait bool) error {
	const (
		failImmediately = 1
		exclusiveLock   = 2
		lockViolation   = syscall.Errno(33)
	)
	flags := uintptr(exclusiveLock)
	if !wait {
		flags |= failImmediately
	}
	var position syscall.Overlapped
	locked, _, err := lockUploadFile.Call(file.Fd(), flags, 0, 1, 0, uintptr(unsafe.Pointer(&position)))
	runtime.KeepAlive(file)
	if locked != 0 {
		return nil
	}
	if errors.Is(err, lockViolation) {
		return ErrUploadConflict
	}
	return err
}
