//go:build !linux

package supervise

import "syscall"

// Own process group. No Pdeathsig outside Linux; production targets Linux.
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true}
}
