package main

import (
	"errors"
	"io"
	"os"
	"sync"
	"syscall"

	"golang.org/x/sys/unix"
)

// 终端的 stdin、stdout 和 stderr 可能共享文件状态标志。用独立管道唤醒
// 等待输入的协程，避免修改终端的 O_NONBLOCK 而导致长回复只写出一部分。
type cliInput struct {
	source              *os.File
	raw                 syscall.RawConn
	wakeRead, wakeWrite *os.File
	mu                  sync.Mutex
	closeOnce           sync.Once
	closeErr            error
}

func newCLIInput(source *os.File) (*cliInput, error) {
	raw, err := source.SyscallConn()
	if err != nil {
		return nil, err
	}
	r, w, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	return &cliInput{source: source, raw: raw, wakeRead: r, wakeWrite: w}, nil
}

func (r *cliInput) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.source == nil {
		return 0, os.ErrClosed
	}
	if len(p) == 0 {
		return 0, nil
	}
	var n int
	var readErr error
	err := r.raw.Control(func(fd uintptr) {
		fds := []unix.PollFd{{Fd: int32(fd), Events: unix.POLLIN}, {Fd: int32(r.wakeRead.Fd()), Events: unix.POLLIN}}
		for {
			_, readErr = unix.Poll(fds, -1)
			if readErr == unix.EINTR {
				continue
			}
			if readErr != nil {
				return
			}
			if fds[1].Revents != 0 {
				readErr = os.ErrClosed
				return
			}
			n, readErr = unix.Read(int(fd), p)
			if readErr == unix.EINTR || readErr == unix.EAGAIN {
				continue
			}
			if readErr == nil && n == 0 {
				readErr = io.EOF
			}
			return
		}
	})
	if err != nil {
		return 0, err
	}
	if readErr != nil {
		return 0, readErr
	}
	return n, nil
}

func (r *cliInput) Close() error {
	r.closeOnce.Do(func() {
		// 先唤醒 Read，再等待读者退出，避免它继续访问已被复用的描述符。
		wakeErr := r.wakeWrite.Close()
		r.mu.Lock()
		defer r.mu.Unlock()
		r.closeErr = errors.Join(wakeErr, r.wakeRead.Close(), r.source.Close())
		r.source = nil
	})
	return r.closeErr
}
