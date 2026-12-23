//go:build ignore

// Writes go-folder.tar.gz, a folder as a sandbox sends it: gzip at its
// fastest level around a tar stream from Go's archive/tar, one header per
// entry with the PAX format and times to the microsecond, folders before
// what they hold and names in byte order. Go writes a plain USTAR header
// whenever it can, so an ASCII name longer than 100 bytes whose time is
// whole seconds is split between the prefix and name fields. Other long
// names, names that are not ASCII and sub-second times get PAX records.
//
//	go run go-folder.go >go-folder.tar.gz
package main

import (
	"archive/tar"
	"compress/gzip"
	"os"
	"strings"
	"time"
)

func main() {
	a := strings.Repeat("a", 60) + "/" + strings.Repeat("b", 60)
	c := strings.Repeat("c", 60) + "/" + strings.Repeat("d", 60)
	g := strings.Repeat("g", 100) + "/" + strings.Repeat("h", 100)
	j := strings.Repeat("j", 90)
	whole := time.Unix(1700000000, 0)
	entries := []struct {
		name    string
		kind    byte
		mode    int64
		content string // or where a link leads
		time    time.Time
	}{
		{".", tar.TypeDir, 0o755, "", whole},
		{a[:60], tar.TypeDir, 0o755, "", whole},
		{a, tar.TypeDir, 0o755, "", whole},
		{a + "/" + strings.Repeat("e", 99), tar.TypeReg, 0o644, "long name part", whole},
		{a + "/link", tar.TypeSymlink, 0o777, "same.txt", whole},
		{a + "/same.txt", tar.TypeReg, 0o644, "under a", whole},
		{c[:60], tar.TypeDir, 0o755, "", whole},
		{c, tar.TypeDir, 0o755, "", whole},
		{c + "/same.txt", tar.TypeReg, 0o755, "under c", whole},
		{strings.Repeat("f", 100), tar.TypeReg, 0o644, "exactly 100", whole},
		{g[:100], tar.TypeDir, 0o755, "", whole},
		{g, tar.TypeDir, 0o755, "", whole},
		{g + "/" + strings.Repeat("i", 60), tar.TypeReg, 0o644, "pax long", whole},
		{j, tar.TypeDir, 0o755, "", whole},
		{j + "/" + strings.Repeat("é", 6) + ".txt", tar.TypeReg, 0o644, "pax unicode", whole},
		{"longlink", tar.TypeSymlink, 0o777, "../" + strings.Repeat("k", 120), whole},
		{"short.txt", tar.TypeReg, 0o644, "short", whole},
		{"sub", tar.TypeDir, 0o755, "", whole},
		{"sub/precise.txt", tar.TypeReg, 0o600, "precise", time.Unix(1700000000, 123456000)},
	}
	z, err := gzip.NewWriterLevel(os.Stdout, gzip.BestSpeed)
	if err != nil {
		panic(err)
	}
	w := tar.NewWriter(z)
	for _, e := range entries {
		h := &tar.Header{Name: e.name, Typeflag: e.kind, Mode: e.mode, ModTime: e.time.Truncate(time.Microsecond), Format: tar.FormatPAX}
		switch e.kind {
		case tar.TypeReg:
			h.Size = int64(len(e.content))
		case tar.TypeSymlink:
			h.Linkname = e.content
		}
		if err := w.WriteHeader(h); err != nil {
			panic(err)
		}
		if e.kind == tar.TypeReg {
			if _, err := w.Write([]byte(e.content)); err != nil {
				panic(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		panic(err)
	}
	if err := z.Close(); err != nil {
		panic(err)
	}
}
