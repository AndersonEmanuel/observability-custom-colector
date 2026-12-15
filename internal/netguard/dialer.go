// Package netguard contains the collector's resolved-address egress policy.
package netguard

import (
	"errors"
	"net"
	"net/netip"
	"syscall"
)

// ErrAddress reports that a destination address is outside the export policy.
var ErrAddress = errors.New("address refused")

// Dialer checks the resolved address of each connection, preventing DNS from bypassing policy.
func Dialer(allowPublic bool) *net.Dialer {
	return &net.Dialer{Control: func(_, resolved string, _ syscall.RawConn) error {
		address, err := netip.ParseAddrPort(resolved)
		if err != nil {
			return ErrAddress
		}
		ip := address.Addr().Unmap()
		if refusedIP(ip) || isPublic(ip) && !allowPublic {
			return ErrAddress
		}
		return nil
	}}
}

func refusedIP(ip netip.Addr) bool {
	return ip.IsUnspecified() || ip.IsMulticast() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsInterfaceLocalMulticast()
}

func isPublic(ip netip.Addr) bool {
	return !ip.IsLoopback() && !ip.IsPrivate() && !netip.MustParsePrefix("100.64.0.0/10").Contains(ip)
}
