package supervise

import "syscall"

// Own process group, and SIGKILL when the manager dies (kill -9 included).
func sysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
}
