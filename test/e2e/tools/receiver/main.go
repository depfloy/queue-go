// Command receiver binds a unix datagram socket and writes every datagram it receives as one
// line to -out. With -no-read it binds and never reads, so the socket buffer fills; on SIGTERM
// it then drains what the kernel kept, so the E2E can see that the buffer really was full.
package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	socket := flag.String("socket", "", "socket path to bind")
	out := flag.String("out", "", "file to append datagrams to, one per line")
	noRead := flag.Bool("no-read", false, "bind but never read until SIGTERM")
	rcvbuf := flag.Int("rcvbuf", 0, "SO_RCVBUF in bytes (0 = system default)")
	flag.Parse()

	_ = os.Remove(*socket)
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: *socket, Net: "unixgram"})
	if err != nil {
		fmt.Fprintln(os.Stderr, "bind:", err)
		os.Exit(1)
	}
	defer os.Remove(*socket)
	if *rcvbuf > 0 {
		if err := conn.SetReadBuffer(*rcvbuf); err != nil {
			fmt.Fprintln(os.Stderr, "rcvbuf:", err)
		}
	}
	file, err := os.OpenFile(*out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "out:", err)
		os.Exit(1)
	}
	defer file.Close()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	fmt.Println("ready")

	buf := make([]byte, 65536)
	read := func(deadline time.Time) bool {
		_ = conn.SetReadDeadline(deadline)
		n, err := conn.Read(buf)
		if err != nil {
			return false
		}
		line := append(append([]byte{}, buf[:n]...), '\n')
		_, _ = file.Write(line)

		return true
	}

	if *noRead {
		<-stop
		for read(time.Now().Add(200 * time.Millisecond)) {
		}

		return
	}

	done := make(chan struct{})
	go func() {
		for {
			n, err := conn.Read(buf)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					close(done)
					return
				}
				continue
			}
			_, _ = file.Write(append(append([]byte{}, buf[:n]...), '\n'))
		}
	}()
	<-stop
	// The reader drains continuously; give it a moment for anything still queued, then close.
	time.Sleep(300 * time.Millisecond)
	_ = conn.Close()
	<-done
}
