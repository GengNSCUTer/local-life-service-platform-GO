package deployment

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/zeromicro/go-zero/zrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

func RPCCredentials() (*tls.Config, error) {
	if !Kubernetes() || os.Getenv("HMDP_KUBERNETES_PLAINTEXT") == "true" {
		return nil, nil
	}
	dir := os.Getenv("HMDP_RPC_TLS_DIR")
	if dir == "" {
		return nil, errors.New("RPC TLS directory is required in Kubernetes")
	}
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key"))
	if err != nil {
		return nil, fmt.Errorf("load RPC certificate: %w", err)
	}
	pem, err := os.ReadFile(filepath.Join(dir, "ca.crt"))
	if err != nil {
		return nil, fmt.Errorf("load RPC CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("RPC CA contains no valid certificates")
	}
	return &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert}, RootCAs: roots}, nil
}

func ConfigureRPCServer(server *zrpc.RpcServer) error {
	config, err := RPCCredentials()
	if err != nil || config == nil {
		return err
	}
	identity := os.Getenv("HMDP_RPC_TLS_IDENTITY")
	if identity == "" || config.Certificates[0].Leaf.VerifyHostname(identity) != nil {
		return errors.New("RPC server certificate must match its Service DNS identity")
	}
	callers := strings.Fields(os.Getenv("HMDP_RPC_TLS_CALLERS"))
	if len(callers) == 0 {
		return errors.New("RPC server requires a TLS caller allowlist")
	}
	config.ClientCAs = config.RootCAs
	config.ClientAuth = tls.RequireAndVerifyClientCert
	config.VerifyConnection = func(state tls.ConnectionState) error {
		for _, name := range state.PeerCertificates[0].DNSNames {
			if slices.Contains(callers, name) {
				return nil
			}
		}
		return errors.New("RPC client certificate identity is not allowed")
	}
	server.AddOptions(grpc.Creds(credentials.NewTLS(config)))
	return nil
}
