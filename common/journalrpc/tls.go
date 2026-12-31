package journalrpc

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"regexp"
)

// The journal endpoint always uses its own trust store, including outside
// Kubernetes. It never inherits the simulation transport or plaintext switch.
func ServerTLSFromEnv() (*tls.Config, error) { return journalTLS(true) }
func ClientTLSFromEnv() (*tls.Config, error) { return journalTLS(false) }

var dnsName = regexp.MustCompile(`^[a-zA-Z0-9-]+(\.[a-zA-Z0-9-]+)*$`)

func journalTLS(server bool) (*tls.Config, error) {
	dir := os.Getenv("HMDP_JOURNAL_RPC_TLS_DIR")
	payment := os.Getenv("HMDP_JOURNAL_RPC_SERVER_NAME")
	trade := os.Getenv("HMDP_JOURNAL_RPC_TRADE_NAME")
	if dir == "" || payment == trade || !dnsName.MatchString(payment) || !dnsName.MatchString(trade) ||
		net.ParseIP(payment) != nil || net.ParseIP(trade) != nil {
		return nil, errors.New("journal RPC requires a TLS directory and distinct Payment and Trade DNS names")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, fmt.Errorf("load journal RPC certificate: %w", err)
	}
	pem, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("journal RPC CA contains no valid certificates")
	}
	local, remote := trade, payment
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}}
	if server {
		local, remote = payment, trade
		cfg.ClientCAs, cfg.ClientAuth = roots, tls.RequireAndVerifyClientCert
	} else {
		cfg.RootCAs, cfg.ServerName = roots, payment
	}
	if !exactDNS(cert.Leaf, local) {
		return nil, errors.New("unexpected local journal RPC certificate identity")
	}
	// Go checks the peer chain, EKU and server hostname first. Additionally
	// reject wildcard or shared DNS identities on either side.
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.VerifiedChains) == 0 || !exactDNS(state.PeerCertificates[0], remote) {
			return errors.New("unexpected journal RPC peer identity")
		}
		return nil
	}
	return cfg, nil
}

func exactDNS(cert *x509.Certificate, name string) bool {
	return cert != nil && len(cert.DNSNames) == 1 && cert.DNSNames[0] == name
}
