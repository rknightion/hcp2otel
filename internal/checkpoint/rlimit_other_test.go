//go:build !linux

package checkpoint_test

import "testing"

func runRlimitFsizeHelper(t *testing.T, _ string) {
	t.Helper()
}
