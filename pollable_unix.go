//go:build unix

package main

import (
	"io"
	"os"
	"syscall"
	"time"
)

// pollableReader returns a reader whose blocked Read can be interrupted
// with SetReadDeadline. An inherited stdin pipe or terminal does not
// support deadlines, so a partial line already read would otherwise be
// stuck in the reader on interrupt. Duping the file and putting the copy
// in non-blocking mode makes those reads pollable. owned is non-nil when
// the caller must close the returned file.
func pollableReader(r io.Reader) (io.Reader, *os.File) {
	f, ok := r.(*os.File)
	if !ok {
		return r, nil
	}
	if err := f.SetReadDeadline(time.Time{}); err == nil {
		return r, nil
	}
	dup, err := syscall.Dup(int(f.Fd()))
	if err != nil {
		return r, nil
	}
	syscall.CloseOnExec(dup)
	if err := syscall.SetNonblock(dup, true); err != nil {
		syscall.Close(dup)
		return r, nil
	}
	nf := os.NewFile(uintptr(dup), f.Name())
	if nf == nil {
		syscall.Close(dup)
		return r, nil
	}
	if err := nf.SetReadDeadline(time.Time{}); err != nil {
		nf.Close()
		return r, nil
	}
	return nf, nf
}
