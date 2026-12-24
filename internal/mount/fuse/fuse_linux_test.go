//go:build linux && !cgofuse

package fusemount

import (
	"slices"
	"testing"
)

func TestAllowOtherChecksPermissions(t *testing.T) {
	extra := make([]string, 1, 4)
	extra[0] = "noatime"
	for _, allow := range []bool{false, true} {
		mo := mountOptions(Options{AllowOther: allow, ExtraOpts: extra})
		if mo.AllowOther != allow || slices.Contains(mo.Options, "default_permissions") != allow {
			t.Errorf("allow-other=%v: got AllowOther=%v, options %q", allow, mo.AllowOther, mo.Options)
		}
		if !slices.Contains(mo.Options, "noatime") {
			t.Errorf("allow-other=%v: extra options are missing from %q", allow, mo.Options)
		}
	}
}
