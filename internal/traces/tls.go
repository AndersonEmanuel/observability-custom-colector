package traces

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"os"
	"sync"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/config"
)

// maxCredentialFile bounds each PEM file that is read.
const maxCredentialFile = 1 << 20

// credentials holds the certificate and client roots of one listener. With a reload interval they
// are read again, at most once per interval, at the next handshake; a failed reading keeps the
// credentials already loaded.
type credentials struct {
	files    config.ReceiverTLS
	interval time.Duration
	now      func() time.Time
	failed   func()

	mutex       sync.Mutex
	certificate *tls.Certificate
	clientRoots *x509.CertPool
	loadedAt    time.Time
}

// listenerTLS returns the TLS settings of one listener, or nil when it serves clear text.
func (server *Server) listenerTLS(files config.ReceiverTLS, settings config.TracesReceiver, prefix string, protocols []string) (*tls.Config, error) {
	if !files.Enabled() {
		return nil, nil
	}
	source := &credentials{files: files, interval: settings.TLSReloadInterval, now: time.Now,
		failed: func() { server.reloadError.Store(true) }}
	if err := source.load(); err != nil {
		return nil, errors.New(prefix + "CERTIFICATE_FILE, " + prefix + "KEY_FILE or " + prefix + "CLIENT_CA_FILE cannot be read")
	}
	minimum := uint16(tls.VersionTLS12)
	if settings.TLSMinimumVersion == "1.3" {
		minimum = tls.VersionTLS13
	}
	base := &tls.Config{MinVersion: minimum, NextProtos: protocols}
	base.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
		certificate, clientRoots := source.current()
		result := base.Clone()
		result.GetConfigForClient = nil
		result.Certificates = []tls.Certificate{*certificate}
		if clientRoots != nil {
			result.ClientAuth = tls.RequireAndVerifyClientCert
			result.ClientCAs = clientRoots
		}
		return result, nil
	}
	return base, nil
}

// current returns the credentials, reading them again when the reload interval has passed.
func (source *credentials) current() (*tls.Certificate, *x509.CertPool) {
	source.mutex.Lock()
	defer source.mutex.Unlock()
	if source.interval > 0 && source.now().Sub(source.loadedAt) >= source.interval {
		if err := source.loadLocked(); err != nil {
			source.loadedAt = source.now() // try again after one more interval
			source.failed()
		}
	}
	return source.certificate, source.clientRoots
}

func (source *credentials) load() error {
	source.mutex.Lock()
	defer source.mutex.Unlock()
	return source.loadLocked()
}

func (source *credentials) loadLocked() error {
	certificatePEM, err := readCredentialFile(source.files.CertificatePath)
	if err != nil {
		return err
	}
	keyPEM, err := readCredentialFile(source.files.KeyPath)
	if err != nil {
		return err
	}
	certificate, err := tls.X509KeyPair(certificatePEM, keyPEM)
	if err != nil {
		return err
	}
	var clientRoots *x509.CertPool
	if source.files.ClientCAPath != "" {
		rootsPEM, err := readCredentialFile(source.files.ClientCAPath)
		if err != nil {
			return err
		}
		clientRoots = x509.NewCertPool()
		if !clientRoots.AppendCertsFromPEM(rootsPEM) {
			return errors.New("no certificate")
		}
	}
	source.certificate, source.clientRoots, source.loadedAt = &certificate, clientRoots, source.now()
	return nil
}

func readCredentialFile(path string) ([]byte, error) {
	file, err := os.Open(path) // #nosec G304 -- a path chosen in the settings
	if err != nil {
		return nil, err
	}
	defer file.Close()
	content, err := io.ReadAll(io.LimitReader(file, maxCredentialFile+1))
	if err != nil {
		return nil, err
	}
	if len(content) > maxCredentialFile {
		return nil, errors.New("too large")
	}
	return content, nil
}
