package vcs

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
)

// LoadCABundle adds all certificates in a PEM file to a copy of the system roots.
func LoadCABundle(path string, rejectHeaders bool) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read forge CA bundle: %w", err)
	}
	roots, err := x509.SystemCertPool()
	if err != nil {
		return nil, err
	}
	for {
		data = bytes.TrimSpace(data)
		block, rest := pem.Decode(data)
		if block == nil || block.Type != "CERTIFICATE" || !bytes.HasPrefix(data, []byte("-----BEGIN CERTIFICATE-----")) || (rejectHeaders && len(block.Headers) != 0) {
			return nil, errors.New("invalid forge CA bundle")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("parse forge CA certificate: %w", err)
		}
		roots.AddCert(cert)
		if len(bytes.TrimSpace(rest)) == 0 {
			return roots, nil
		}
		data = rest
	}
}
