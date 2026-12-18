//go:build !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd && !windows

package media

import (
	"errors"
	"os"
)

// claimUploadFile reports when the host lacks a supported cross-process file claim.
func claimUploadFile(*os.File, bool) error { return errors.ErrUnsupported }
