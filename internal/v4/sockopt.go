package v4

import (
	"net"
	"syscall"
	"time"
)

// notSentLowat bounds the unsent bytes the kernel keeps for the tunnel
// socket. Without it, a large kernel send buffer on a slow uplink becomes a
// queue that interactive frames wait behind (bufferbloat inside the host).
const notSentLowat = 16 << 10

// tuneTunnel sets keepalive, TCP_NODELAY and TCP_NOTSENT_LOWAT on a tunnel
// connection. Failures are ignored: the options improve latency but are not
// needed for correctness.
func tuneTunnel(c net.Conn) {
	tc, ok := c.(*net.TCPConn)
	if !ok {
		return
	}
	tc.SetKeepAlive(true)
	tc.SetKeepAlivePeriod(30 * time.Second)
	tc.SetNoDelay(true)
	if tcpNotSentLowat == 0 {
		return
	}
	if raw, err := tc.SyscallConn(); err == nil {
		raw.Control(func(fd uintptr) {
			syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotSentLowat, notSentLowat)
		})
	}
}

// notSentLowatOf reads the option back (tests).
func notSentLowatOf(c net.Conn) (int, error) {
	tc, ok := c.(*net.TCPConn)
	if !ok || tcpNotSentLowat == 0 {
		return 0, nil
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var v int
	var gerr error
	raw.Control(func(fd uintptr) {
		v, gerr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotSentLowat)
	})
	return v, gerr
}
