package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateSeparateIdentities(t *testing.T) {
	dir := t.TempDir()
	if err := generate(dir); err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) || bytes.Contains(ca, []byte("PRIVATE KEY")) {
		t.Fatal("expected a public CA certificate only")
	}
	load := func(name string) *x509.Certificate {
		t.Helper()
		path := filepath.Join(dir, name+".pem")
		pair, err := tls.LoadX509KeyPair(path, path)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(pair.Certificate[0])
		if err != nil {
			t.Fatal(err)
		}
		if cert.IsCA {
			t.Fatalf("%s must be a leaf certificate", name)
		}
		if _, err := cert.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}); err != nil {
			t.Fatalf("invalid %s client identity: %v", name, err)
		}
		return cert
	}
	server, client := load("server"), load("client")
	if bytes.Equal(server.RawSubjectPublicKeyInfo, client.RawSubjectPublicKeyInfo) {
		t.Fatal("broker and client share a key")
	}
	for _, host := range []string{"localhost", "127.0.0.1", "kafka-secure"} {
		if _, err := server.Verify(x509.VerifyOptions{Roots: roots, DNSName: host}); err != nil {
			t.Fatalf("broker TLS identity for %s: %v", host, err)
		}
	}
	if _, err := client.Verify(x509.VerifyOptions{Roots: roots}); err == nil {
		t.Fatal("client certificate usable as a server certificate")
	}
}
