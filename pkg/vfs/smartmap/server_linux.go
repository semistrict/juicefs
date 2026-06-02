//go:build linux && cgo
// +build linux,cgo

/*
 * JuiceFS, Copyright 2026 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package smartmap

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"syscall"

	"github.com/juicedata/juicefs/pkg/meta"
	"github.com/juicedata/juicefs/pkg/utils"
	"github.com/juicedata/juicefs/pkg/vfs"
	"golang.org/x/sys/unix"
)

var logger = utils.GetLogger("juicefs")

const (
	uffdSocketPayloadSize = 64 << 10
	uffdHugePageSize      = 2 << 20
)

var smartmapFDSize = 4

type UFFDExtent struct {
	FileOffset uint64 `json:"file_offset"`
	Length     uint64 `json:"length"`
	ShmOffset  uint64 `json:"shm_offset"`
}

// Start serves Smartmap UFFD memory requests for a mounted VFS instance on socketPath.
func Start(v *vfs.VFS, socketPath string) (func(), error) {
	return StartWithOptions(v, socketPath, Options{})
}

func StartWithOptions(v *vfs.VFS, socketPath string, options Options) (func(), error) {
	if socketPath == "" {
		return func() {}, nil
	}
	options = normalizeOptions(options)
	maxResidentPages, err := validateOptions(options)
	if err != nil {
		return nil, err
	}
	if st, err := os.Lstat(socketPath); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("refusing to remove non-socket smartmap path: %s", socketPath)
		}
		if err := os.Remove(socketPath); err != nil {
			return nil, fmt.Errorf("remove stale smartmap socket: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("inspect smartmap socket path: %w", err)
	}
	lis, err := net.ListenUnix("unix", &net.UnixAddr{Name: socketPath, Net: "unix"})
	if err != nil {
		return nil, fmt.Errorf("listen on smartmap socket: %w", err)
	}
	if err := os.Chmod(socketPath, 0600); err != nil {
		_ = lis.Close()
		_ = os.Remove(socketPath)
		return nil, fmt.Errorf("chmod smartmap socket: %w", err)
	}

	done := make(chan struct{})
	cache := newUFFDSharedCache(uffdSharedCacheOptions{
		maxResidentPages:    maxResidentPages,
		evictionPolicy:      options.EvictionPolicy,
		probeCandidatePages: options.ProbeCandidatePages,
		probeEvictPages:     options.ProbeEvictPages,
		probeMonitorMillis:  options.ProbeMonitorMillis,
	})
	var once sync.Once
	var sessions sync.WaitGroup
	var sessionsMu sync.Mutex
	conns := make(map[*net.UnixConn]struct{})
	stop := func() {
		once.Do(func() {
			close(done)
			_ = lis.Close()
			sessionsMu.Lock()
			for conn := range conns {
				_ = conn.Close()
			}
			sessionsMu.Unlock()
			sessions.Wait()
			cache.close()
			_ = os.Remove(socketPath)
		})
	}

	go func() {
		for {
			conn, err := lis.AcceptUnix()
			if err != nil {
				select {
				case <-done:
				default:
					logger.Warnf("accept smartmap socket %s: %s", socketPath, err)
				}
				return
			}
			sessionsMu.Lock()
			select {
			case <-done:
				sessionsMu.Unlock()
				_ = conn.Close()
				return
			default:
			}
			conns[conn] = struct{}{}
			sessions.Add(1)
			sessionsMu.Unlock()
			go func() {
				defer func() {
					sessionsMu.Lock()
					delete(conns, conn)
					sessionsMu.Unlock()
					sessions.Done()
				}()
				handleUFFDConn(v, conn, done, cache)
			}()
		}
	}()

	logger.Infof("serving Smartmap userfaultfd requests on %s", socketPath)
	return stop, nil
}

func normalizeOptions(options Options) Options {
	if options.ResidentSize > 0 && options.EvictionPolicy == "" {
		options.EvictionPolicy = uffdEvictionPolicyProbe
	}
	return options
}

func validateOptions(options Options) (int, error) {
	switch options.EvictionPolicy {
	case "", "lru", uffdEvictionPolicyProbe:
	default:
		return 0, fmt.Errorf("unsupported smartmap eviction policy: %s", options.EvictionPolicy)
	}
	if options.ProbeCandidatePages < 0 {
		return 0, fmt.Errorf("probe candidate pages must be non-negative, got %d", options.ProbeCandidatePages)
	}
	if options.ProbeEvictPages < 0 {
		return 0, fmt.Errorf("probe evict pages must be non-negative, got %d", options.ProbeEvictPages)
	}
	if options.ProbeMonitorMillis < 0 {
		return 0, fmt.Errorf("probe monitor milliseconds must be non-negative, got %d", options.ProbeMonitorMillis)
	}
	if options.ResidentSize == 0 {
		if options.EvictionPolicy == uffdEvictionPolicyProbe {
			return 0, errors.New("probe eviction requires smartmap resident size")
		}
		return 0, nil
	}
	if options.ResidentSize%uffdHugePageSize != 0 {
		return 0, fmt.Errorf("smartmap resident size must be a %d-byte multiple", uffdHugePageSize)
	}
	pages := options.ResidentSize / uffdHugePageSize
	if pages > uint64(int(^uint(0)>>1)) {
		return 0, fmt.Errorf("smartmap resident size is too large: %d", options.ResidentSize)
	}
	return int(pages), nil
}

func handleUFFDConn(v *vfs.VFS, conn *net.UnixConn, done <-chan struct{}, cache *uffdSharedCache) {
	defer conn.Close()
	sock := smartmapConn{conn: conn}
	frame, fds, err := sock.readFrame()
	if err != nil {
		for _, fd := range fds {
			_ = syscall.Close(fd)
		}
		sock.writeFatal(err)
		return
	}
	handleSmartmapSession(v, sock, done, cache, frame, fds)
}

type smartmapConn struct {
	conn *net.UnixConn
}

func (c smartmapConn) readFrame() (smartmapFrame, []int, error) {
	payload := make([]byte, uffdSocketPayloadSize)
	oob := make([]byte, syscall.CmsgSpace(smartmapFDSize))
	n, oobn, flags, _, err := c.conn.ReadMsgUnix(payload, oob)
	if err != nil {
		return smartmapFrame{}, nil, fmt.Errorf("read smartmap socket message: %w", err)
	}
	fds, err := parseSmartmapFrameFDs(oob[:oobn])
	if err != nil {
		return smartmapFrame{}, nil, err
	}
	if flags&unix.MSG_CTRUNC != 0 {
		closeUFFDSharedFDs(fds)
		return smartmapFrame{}, nil, errors.New("smartmap socket control message truncated")
	}
	if flags&unix.MSG_TRUNC != 0 {
		closeUFFDSharedFDs(fds)
		return smartmapFrame{}, nil, errors.New("smartmap socket payload truncated")
	}
	var frame smartmapFrame
	dec := json.NewDecoder(bytes.NewReader(payload[:n]))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&frame); err != nil {
		closeUFFDSharedFDs(fds)
		return smartmapFrame{}, nil, fmt.Errorf("parse smartmap frame: %w", err)
	}
	if err := validateSmartmapFrameFDs(frame, fds); err != nil {
		closeUFFDSharedFDs(fds)
		return smartmapFrame{}, nil, err
	}
	return frame, fds, nil
}

func parseSmartmapFrameFDs(oob []byte) ([]int, error) {
	msgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, fmt.Errorf("parse smartmap control message: %w", err)
	}
	var fds []int
	for i := range msgs {
		rights, err := syscall.ParseUnixRights(&msgs[i])
		if err != nil {
			for _, fd := range fds {
				_ = syscall.Close(fd)
			}
			return nil, fmt.Errorf("parse smartmap unix rights: %w", err)
		}
		fds = append(fds, rights...)
	}
	return fds, nil
}

func validateSmartmapFrameFDs(frame smartmapFrame, fds []int) error {
	switch frame.FD {
	case "":
		if len(fds) != 0 {
			return fmt.Errorf("smartmap frame %s expected no fds, got %d", frame.Type, len(fds))
		}
	case smartmapFDMemory:
		if len(fds) != 1 {
			return fmt.Errorf("smartmap frame %s expected exactly one %s fd, got %d", frame.Type, frame.FD, len(fds))
		}
	default:
		return fmt.Errorf("smartmap frame %s has unsupported fd purpose %q", frame.Type, frame.FD)
	}
	return nil
}

func (c smartmapConn) writeFrame(frame smartmapFrame) error {
	if frame.FD != "" {
		return fmt.Errorf("smartmap frame %s must use writeFrameWithFD for fd purpose %q", frame.Type, frame.FD)
	}
	payload, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	_, _, err = c.conn.WriteMsgUnix(payload, nil, nil)
	return err
}

func (c smartmapConn) writeFrameWithFD(frame smartmapFrame, purpose string, fd int) error {
	switch purpose {
	case smartmapFDMemory:
	default:
		return fmt.Errorf("unsupported smartmap fd purpose %q", purpose)
	}
	if fd < 0 {
		return fmt.Errorf("invalid smartmap %s fd: %d", purpose, fd)
	}
	frame.FD = purpose
	payload, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	_, _, err = c.conn.WriteMsgUnix(payload, syscall.UnixRights(fd), nil)
	return err
}

func (c smartmapConn) writeFatal(err error) {
	if err == nil {
		return
	}
	_ = c.writeFrame(smartmapFrame{Type: smartmapFrameFatal, Error: err.Error()})
}

func peerMetaContext(conn *net.UnixConn) meta.Context {
	var cred *unix.Ucred
	raw, err := conn.SyscallConn()
	if err == nil {
		_ = raw.Control(func(fd uintptr) {
			cred, err = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
		})
	}
	if err != nil || cred == nil {
		return meta.Background()
	}
	return meta.NewContext(uint32(cred.Pid), cred.Uid, []uint32{cred.Gid})
}

func unixConnFD(conn *net.UnixConn) (int, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return -1, fmt.Errorf("get smartmap socket fd: %w", err)
	}
	connFd := -1
	if err := raw.Control(func(fd uintptr) {
		connFd = int(fd)
	}); err != nil {
		return -1, fmt.Errorf("inspect smartmap socket fd: %w", err)
	}
	return connFd, nil
}

func hasPollEvent(revents int16, event int16) bool {
	return revents&event != 0
}
