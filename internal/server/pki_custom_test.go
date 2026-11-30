package server

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/itmisx/open-iot-core/internal/config"
	"github.com/itmisx/open-iot-core/internal/mqtt/reason"
	"github.com/itmisx/open-iot-core/internal/node"
	"github.com/itmisx/open-iot-core/internal/pki"
)

func TestDefaultSingleCA(t *testing.T) {
	r := newTestRig(t, nil)
	entries, err := os.ReadDir(r.dd.Path(node.DirPKI))
	if err != nil {
		t.Fatal(err)
	}
	expected := map[string]bool{"ca.pem": true, "ca.key": true, "server.pem": true, "server.key": true}
	if len(entries) != len(expected) {
		t.Fatalf("unexpected PKI files: %v", entries)
	}
	for _, entry := range entries {
		if !expected[entry.Name()] {
			t.Fatalf("unexpected file: %s", entry.Name())
		}
	}

	ca, err := LoadCA(r.dd, &r.cfg, func() int64 { return time.Now().UnixMilli() })
	if err != nil {
		t.Fatal(err)
	}
	chain, err := pki.ParseCertChainPEM(ca.ChainPEM())
	if err != nil || len(chain) != 1 {
		t.Fatalf("chain = %v, %v", chain, err)
	}
	if err := chain[0].CheckSignatureFrom(chain[0]); err != nil {
		t.Fatal(err)
	}
	issued, err := ca.IssueKeyPair(pki.IssueRequest{CommonName: "device"})
	if err != nil {
		t.Fatal(err)
	}
	if err := issued.Cert.CheckSignatureFrom(chain[0]); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(r.dd.Path(node.DirPKI, fileCAKey))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("key permissions: %v, %v", info, err)
	}
}

func TestCustomCATLS(t *testing.T) {
	now := time.Now().UnixMilli()
	root, err := pki.CreateRootCA(pki.CARequest{CommonName: "Company Root", MaxPathLen: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	issuer := root
	chain := pki.EncodeCertPEM(root.Cert.Raw)

	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "ca.key")
	if err := os.WriteFile(certPath, chain, 0o444); err != nil {
		t.Fatal(err)
	}

	if err := pki.WriteKeyFile(keyPath, issuer.Key); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(keyPath, 0o400); err != nil {
		t.Fatal(err)
	}
	keyBefore, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	r := newTestRig(t, func(c *config.Config) {
		c.PKI.CACertFile = certPath
		c.PKI.CAKeyFile = keyPath
	})
	ca, err := LoadCA(r.dd, &r.cfg, func() int64 { return time.Now().UnixMilli() })
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(ca.ChainPEM(), chain) {
		t.Fatal("CA chain changed")
	}
	if err := InitPKI(r.dd, &r.cfg, now); !errors.Is(err, ErrPKIExists) {
		t.Fatalf("second init: %v", err)
	}
	after, err := os.ReadFile(keyPath)
	if err != nil || !bytes.Equal(after, keyBefore) {
		t.Fatal("external key was changed")
	}
	after, err = os.ReadFile(certPath)
	if err != nil || !bytes.Equal(after, chain) {
		t.Fatal("external CA was changed")
	}
	cert := r.issue("custom-device")
	r.start()
	// The device trusts the supplied self-signed CA.
	roots := x509.NewCertPool()
	roots.AddCert(root.Cert)
	conn, err := tls.Dial("tcp", r.s.MQTTAddrs()[0], &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	if err != nil {
		t.Fatal(err)
	}
	conn.Close()
	c, err := r.dial(&cert)
	if err != nil {
		t.Fatal(err)
	}
	defer c.nc.Close()
	if ack := c.connect("custom-device"); ack.Code != reason.Success {
		t.Fatalf("connect: %v", ack.Code)
	}
}

func TestCustomCARejectsInvalidMaterial(t *testing.T) {
	now := time.Now().UnixMilli()
	root, err := pki.CreateRootCA(pki.CARequest{CommonName: "Root", MaxPathLen: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	other, err := pki.CreateRootCA(pki.CARequest{CommonName: "Other"}, now)
	if err != nil {
		t.Fatal(err)
	}
	issuer, err := pki.CreateIssuingCA(root, pki.CARequest{CommonName: "Issuer"}, now)
	if err != nil {
		t.Fatal(err)
	}
	goodCA, err := configuredCA(root, ptrDefaultConfig(), func() int64 { return now })
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := goodCA.IssueKeyPair(pki.IssueRequest{CommonName: "leaf"})
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := pki.ParsePrivateKeyPEM(leaf.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	noSign := *root.Cert
	noSign.KeyUsage = x509.KeyUsageDigitalSignature
	der, err := x509.CreateCertificate(rand.Reader, &noSign, &noSign, root.Key.Public(), root.Key)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		cert []byte
		key  *pki.Bundle
		at   int64
	}{
		{"mismatch", pki.EncodeCertPEM(root.Cert.Raw), other, now},
		{"expired", pki.EncodeCertPEM(root.Cert.Raw), root, root.Cert.NotAfter.Add(time.Second).UnixMilli()},
		{"future", pki.EncodeCertPEM(root.Cert.Raw), root, root.Cert.NotBefore.Add(-time.Second).UnixMilli()},
		{"not-ca", leaf.CertPEM, &pki.Bundle{Cert: leaf.Cert, Key: leafKey}, now},
		{"no-cert-sign", pki.EncodeCertPEM(der), root, now},
		{"intermediate-chain", append(pki.EncodeCertPEM(issuer.Cert.Raw), pki.EncodeCertPEM(root.Cert.Raw)...), issuer, now},
		{"intermediate-only", pki.EncodeCertPEM(issuer.Cert.Raw), issuer, now},
		{"wrong-root", append(pki.EncodeCertPEM(issuer.Cert.Raw), pki.EncodeCertPEM(other.Cert.Raw)...), issuer, now},
		{"malformed", []byte("not PEM"), root, now},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.Default()
			dir := t.TempDir()
			cfg.PKI.CACertFile = filepath.Join(dir, "ca.pem")
			cfg.PKI.CAKeyFile = filepath.Join(dir, "ca.key")
			if err := os.WriteFile(cfg.PKI.CACertFile, tc.cert, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := pki.WriteKeyFile(cfg.PKI.CAKeyFile, tc.key.Key); err != nil {
				t.Fatal(err)
			}
			dd, err := node.Open(filepath.Join(dir, "data"))
			if err != nil {
				t.Fatal(err)
			}
			if err := InitPKI(dd, &cfg, tc.at); err == nil {
				t.Fatal("invalid external CA accepted")
			}
			if _, err := os.Stat(dd.Path(node.DirPKI, fileCAKey)); !os.IsNotExist(err) {
				t.Fatal("generated replacement CA")
			}
		})
	}
}

func ptrDefaultConfig() *config.Config { c := config.Default(); return &c }

func TestInitDoesNotReplacePartialPKI(t *testing.T) {
	for _, name := range []string{fileCACert, fileServerKey, fileCAKey} {
		t.Run(name, func(t *testing.T) {
			r := newTestRig(t, nil)
			before, err := os.ReadFile(r.dd.Path(node.DirPKI, fileServerCert))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(r.dd.Path(node.DirPKI, name)); err != nil {
				t.Fatal(err)
			}
			err = InitPKI(r.dd, &r.cfg, time.Now().UnixMilli())
			if err == nil || errors.Is(err, ErrPKIExists) {
				t.Fatalf("partial PKI must fail, got %v", err)
			}
			after, err := os.ReadFile(r.dd.Path(node.DirPKI, fileServerCert))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("replaced CA")
			}
		})
	}
}
