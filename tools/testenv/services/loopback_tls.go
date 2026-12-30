package services

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"time"
)

const (
	loopbackServerName          = "localhost"
	loopbackCertificateLifetime = 24 * time.Hour
)

type loopbackTLSMaterial struct {
	authority   []byte
	certificate []byte
	key         []byte
}

// newLoopbackTLSMaterial creates a one-day CA and a server certificate valid only
// for localhost. Leaving 127.0.0.1 off the certificate lets tests prove that a
// client verifies the server name instead of only the trust chain.
func newLoopbackTLSMaterial(now time.Time) (loopbackTLSMaterial, error) {
	authorityKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return loopbackTLSMaterial{}, fmt.Errorf("create loopback TLS CA key: %w", err)
	}
	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return loopbackTLSMaterial{}, fmt.Errorf("create loopback TLS server key: %w", err)
	}
	authority := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "golib loopback fixture CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(loopbackCertificateLifetime),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	authorityDER, err := x509.CreateCertificate(rand.Reader, authority, authority, &authorityKey.PublicKey, authorityKey)
	if err != nil {
		return loopbackTLSMaterial{}, fmt.Errorf("create loopback TLS CA: %w", err)
	}
	server := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: loopbackServerName},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(loopbackCertificateLifetime),
		DNSNames:    []string{loopbackServerName},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	serverDER, err := x509.CreateCertificate(rand.Reader, server, authority, &serverKey.PublicKey, authorityKey)
	if err != nil {
		return loopbackTLSMaterial{}, fmt.Errorf("create loopback TLS server certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		return loopbackTLSMaterial{}, fmt.Errorf("encode loopback TLS server key: %w", err)
	}
	return loopbackTLSMaterial{
		authority:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: authorityDER}),
		certificate: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}),
		key:         pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}, nil
}
