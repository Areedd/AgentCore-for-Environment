package main

import (
	"bytes"
	"io"
	"os"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// 用同一双向描述符模拟终端的标准输入和输出。长中文回复超过发送缓冲区，
// 接收端开始读取后应完整送达，且关闭输入时应能唤醒等待读取的协程。
func TestSharedStdioBackpressure(t *testing.T) {
	fds, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	source := os.NewFile(uintptr(fds[0]), "shared-stdin")
	defer source.Close()
	peer := os.NewFile(uintptr(fds[1]), "peer")
	defer peer.Close()
	fd, err := unix.Dup(fds[0])
	if err != nil {
		t.Fatal(err)
	}
	out := os.NewFile(uintptr(fd), "shared-stdout")
	defer out.Close()
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, 4096); err != nil {
		t.Fatal(err)
	}
	input, err := newCLIInput(source)
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_NONBLOCK != 0 {
		t.Fatalf("shared output flags changed: %x, %v", flags, err)
	}

	want := bytes.Repeat([]byte("正在整理结果。"), 8192)
	written := make(chan error, 1)
	go func() {
		_, err := out.Write(want)
		if err != nil {
			_ = unix.Shutdown(fd, unix.SHUT_WR)
		}
		written <- err
	}()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(peer, got); err != nil {
		t.Fatal(err)
	}
	if err := <-written; err != nil || !bytes.Equal(got, want) {
		t.Fatalf("incomplete output: %v", err)
	}

	read := make(chan error, 1)
	go func() { _, err := input.Read(make([]byte, 1)); read <- err }()
	go input.Close()
	select {
	case err := <-read:
		if err != os.ErrClosed {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		_ = unix.Shutdown(fds[1], unix.SHUT_WR)
		t.Fatal("closing input did not wake reader")
	}
}
