//go:build unix

package depfloyqueue

import "syscall"

// maxIdleSockets bounds the sockets a sender keeps open between sends. A worker running N jobs
// at once converges on N sockets.
const maxIdleSockets = 32

// sender writes datagrams to a unix socket path. It is safe for concurrent use and holds no
// lock while writing.
//
// Each send takes an unconnected, non-blocking SOCK_DGRAM socket from a small pool (or opens
// one), calls sendto(2) once, and returns the socket to the pool:
//   - non-blocking: a full receive buffer returns EAGAIN/ENOBUFS at once instead of parking
//     the job's goroutine (net.UnixConn would wait for the socket to become writable);
//   - one socket per concurrent send: on darwin, a non-blocking sendto on a socket another
//     thread is sending on fails with EAGAIN (send-buffer lock), which dropped events at
//     --concurrency=4 in the E2E;
//   - unconnected: the path is resolved on every send, so a receiver that recreates its socket
//     is picked up without reconnecting;
//   - inline, no queue or goroutine: nothing is lost when queue:work exits;
//   - a new SockaddrUnix per send: syscall.Sendto writes into the sockaddr's internal buffer,
//     so sharing one between goroutines is a data race (found by the -race E2E run).
//
// Every error (path missing, refused, not a socket, too long, buffer full) drops the datagram.
type sender struct {
	path string
	idle chan int
}

func newSender(path string) *sender {
	return &sender{path: path, idle: make(chan int, maxIdleSockets)}
}

func openSocket() int {
	fd, err := syscall.Socket(syscall.AF_UNIX, syscall.SOCK_DGRAM, 0)
	if err != nil {
		return -1
	}
	syscall.CloseOnExec(fd)
	if err := syscall.SetNonblock(fd, true); err != nil {
		_ = syscall.Close(fd)
		return -1
	}

	return fd
}

// send writes b as one datagram, or drops it.
func (s *sender) send(b []byte) {
	var fd int
	select {
	case fd = <-s.idle:
	default:
		if fd = openSocket(); fd < 0 {
			return
		}
	}
	_ = syscall.Sendto(fd, b, syscall.MSG_DONTWAIT, &syscall.SockaddrUnix{Name: s.path})
	select {
	case s.idle <- fd:
	default:
		_ = syscall.Close(fd)
	}
}
