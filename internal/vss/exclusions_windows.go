package vss

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/windows/registry"
)

// Scope the process-wide snapshot lock to the registry change and the VSS
// operation. Never remove the key or change another application's values.
func CreateImageVolumes(volumes []string, timeout time.Duration, onErr ErrorHandler, rules []string) (set *Set, err error) {
	createMu.Lock()
	defer createMu.Unlock()
	if len(rules) > 0 {
		if len(volumes) == 0 {
			return nil, fmt.Errorf("image exclusions require a VSS volume")
		}
		k, _, e := registry.CreateKey(registry.LOCAL_MACHINE, `SYSTEM\CurrentControlSet\Control\BackupRestore\FilesNotToSnapshot`, registry.SET_VALUE|registry.QUERY_VALUE)
		if e != nil {
			return nil, e
		}
		defer k.Close()
		const name = "BackupZit-Glacier-Image-VSS"
		if _, _, e = k.GetValue(name, nil); e != registry.ErrNotExist {
			return nil, fmt.Errorf("check existing FilesNotToSnapshot value %s before starting: %v", name, e)
		}
		if e = k.SetStringsValue(name, rules); e != nil {
			return nil, e
		}
		defer func() {
			if e := k.DeleteValue(name); e != nil {
				if set != nil {
					e = errors.Join(e, set.Close())
					set = nil
				}
				err = fmt.Errorf("remove FilesNotToSnapshot value %s: %w", name, e)
			}
		}()
	}
	return createVolumes(volumes, timeout, onErr), nil
}
