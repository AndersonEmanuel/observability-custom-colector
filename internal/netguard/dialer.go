// Package netguard contains the collector's resolved-address egress policy.
package netguard

import (
	"errors"
	"net"
	"net/netip"
	"syscall"
	"time"
)

// ErrAddress reports that a destination address is outside the export policy.
var ErrAddress = errors.New("address refused")

// Dialer checks the resolved address of each connection, preventing DNS from bypassing policy.
func Dialer(allowPublic bool) *net.Dialer {
	// The HTTP transport may detach a dial from the request context.
	return &net.Dialer{Timeout: 30 * time.Second, Control: func(_, resolved string, _ syscall.RawConn) error {
		address, err := netip.ParseAddrPort(resolved)
		if err != nil {
			return ErrAddress
		}
		ipAddress := address.Addr().Unmap()
		if refusedIP(ipAddress) || isPublic(ipAddress) && !allowPublic {
			return ErrAddress
		}
		return nil
	}}
}

func refusedIP(address netip.Addr) bool {
	return address.IsUnspecified() || address.IsMulticast() || address.IsLinkLocalUnicast() || address.IsLinkLocalMulticast() || address.IsInterfaceLocalMulticast()
}

func isPublic(address netip.Addr) bool {
	return !address.IsLoopback() && !address.IsPrivate() && !netip.MustParsePrefix("100.64.0.0/10").Contains(address)
}
