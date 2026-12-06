//go:build !unix

package depfloyqueue

// sender is a no-op where unix datagram sockets are not available.
type sender struct{}

func newSender(string) *sender { return &sender{} }

func (*sender) send([]byte) {}
