//go:build !unix

package main

import (
	"io"
	"os"
)

func pollableReader(r io.Reader) (io.Reader, *os.File) {
	return r, nil
}
