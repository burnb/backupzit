package imaging

import (
	"slices"
	"testing"
)

func TestImageExclusions(t *testing.T) {
	files := []string{`C:\Users\A B\disk.vhdx`, `C:\Temp\`, `C:\$Recycle.Bin\*.* /s`}
	got, e := ImageExclusions(files)
	if e != nil || !slices.Equal(got, []string{files[0], `C:\Temp\*.* /s`, files[2]}) {
		t.Fatal(got, e)
	}
	for _, p := range []string{`C:\`, `C:\*.* /s`, `C:\..\temp`, `..\evil`, `\\host\share`, "C:\\bad\x00name"} {
		if _, e := ImageExclusions([]string{p}); e == nil {
			t.Fatal(p)
		}
	}
}
