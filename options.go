package nats

import (
	"bytes"
	"context"
	"crypto/tls"
	"net"
	"net/url"
	"reflect"
	"slices"

	broadcast "github.com/go-hypercube/hypercube-broadcast"
	sdk "github.com/nats-io/nats.go"
)

// Options combines explicit NATS endpoints/native options and bounded fanout limits.
type (
	Options struct {
		Fanout        broadcast.FanoutOptions
		ClientOptions sdk.Options
	}
	// contextDialer is required for borrowed native dialers because Dial alone cannot
	// receive this operation's cancellation budget. Their opaque state remains borrowed.
	contextDialer interface {
		DialContext(context.Context, string, string) (net.Conn, error)
	}
)

// normalize validates/snapshots native input without I/O and owns recovery policy.
func normalize(o Options) (Options, error) {
	var err error
	o.Fanout, err = o.Fanout.Normalize()
	if err != nil {
		return o, err
	}
	n := o.ClientOptions
	if n.InProcessServer != nil {
		return o, broadcast.ErrInvalidOptions
	}
	endpoints := append([]string(nil), n.Servers...)
	if n.Url != "" {
		endpoints = append([]string{n.Url}, endpoints...)
	}
	if len(endpoints) == 0 {
		return o, broadcast.ErrInvalidOptions
	}
	auth := 0
	if n.User != "" || n.Password != "" || n.UserInfo != nil {
		auth++
	}
	if n.Token != "" || n.TokenHandler != nil {
		auth++
	}
	if n.UserJWT != nil || n.Nkey != "" {
		auth++
	}
	if auth > 1 || n.UserJWT != nil && n.Nkey != "" || (n.Nkey != "" || n.UserJWT != nil) && n.SignatureCB == nil || n.Token != "" && n.TokenHandler != nil || n.UserInfo != nil && (n.User != "" || n.Password != "") {
		return o, broadcast.ErrInvalidOptions
	}
	urlAuth := 0
	for _, endpoint := range endpoints {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || (u.Scheme != "nats" && u.Scheme != "tls") || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
			return o, broadcast.ErrInvalidOptions
		}
		if u.User != nil && auth > 0 {
			return o, broadcast.ErrInvalidOptions
		}
		if u.User != nil {
			if _, basic := u.User.Password(); basic {
				urlAuth |= 1
			} else {
				urlAuth |= 2
			}
		}
	}
	if urlAuth == 3 {
		return o, broadcast.ErrInvalidOptions
	}
	n.Servers = slices.Clone(n.Servers)
	n.WebSocketConnectionHeaders = n.WebSocketConnectionHeaders.Clone()
	if n.AllowMultipathTCP != nil {
		value := *n.AllowMultipathTCP
		n.AllowMultipathTCP = &value
	}
	if n.CustomDialer != nil {
		v := reflect.ValueOf(n.CustomDialer)
		if (v.Kind() == reflect.Pointer || v.Kind() == reflect.Func || v.Kind() == reflect.Interface || v.Kind() == reflect.Map || v.Kind() == reflect.Slice || v.Kind() == reflect.Chan) && v.IsNil() {
			return o, broadcast.ErrInvalidOptions
		}
		if _, ok := n.CustomDialer.(contextDialer); !ok {
			return o, broadcast.ErrInvalidOptions
		}
	}
	if n.Dialer == nil && n.AllowMultipathTCP != nil && n.CustomDialer == nil {
		n.Dialer = &net.Dialer{}
	}
	if n.Dialer != nil {
		original := n.Dialer
		copy := &net.Dialer{Timeout: original.Timeout, Deadline: original.Deadline, LocalAddr: original.LocalAddr, FallbackDelay: original.FallbackDelay, KeepAlive: original.KeepAlive, KeepAliveConfig: original.KeepAliveConfig, Control: original.Control, ControlContext: original.ControlContext}
		copy.SetMultipathTCP(original.MultipathTCP())
		if n.AllowMultipathTCP != nil && n.CustomDialer == nil {
			copy.SetMultipathTCP(*n.AllowMultipathTCP)
		}
		copy.LocalAddr, err = cloneLocalAddress(original.LocalAddr)
		if err != nil {
			return o, err
		}
		if r := original.Resolver; r != nil {
			copy.Resolver = &net.Resolver{PreferGo: r.PreferGo, StrictErrors: r.StrictErrors, Dial: r.Dial}
		}
		n.Dialer = copy
	}
	if n.TLSConfig != nil {
		if n.TLSConfig.InsecureSkipVerify {
			return o, broadcast.ErrInvalidOptions
		}
		n.TLSConfig = cloneTLS(n.TLSConfig)
	}
	n.AllowReconnect = false
	n.RetryOnFailedConnect = false
	n.ReconnectBufSize = -1
	n.ReconnectOnFlusherError = false
	n.MaxReconnect = 0
	n.PingInterval = 0
	n.MaxPingsOut = 1
	n.NoRandomize = true
	n.SkipHostLookup = true
	n.Timeout = o.Fanout.Timeout
	n.FlusherTimeout = o.Fanout.Timeout
	n.SubChanLen = o.Fanout.BufferEvents
	n.WriteBufferSize = 4096
	n.SkipSubjectValidation = false
	o.ClientOptions = n
	return o, nil
}

// cloneCertificate snapshots mutable wire representations; parsed Leaf and
// PrivateKey are borrowed immutable crypto objects, not copied mutexes.
func cloneCertificate(c tls.Certificate) tls.Certificate {
	c.Certificate = slices.Clone(c.Certificate)
	for i := range c.Certificate {
		c.Certificate[i] = bytes.Clone(c.Certificate[i])
	}
	c.OCSPStaple = bytes.Clone(c.OCSPStaple)
	c.SignedCertificateTimestamps = slices.Clone(c.SignedCertificateTimestamps)
	for i := range c.SignedCertificateTimestamps {
		c.SignedCertificateTimestamps[i] = bytes.Clone(c.SignedCertificateTimestamps[i])
	}
	c.SupportedSignatureAlgorithms = slices.Clone(c.SupportedSignatureAlgorithms)
	return c
}

// cloneTLS preserves verification while snapshotting exposed mutable collections.
//
//nolint:staticcheck // Snapshot the deprecated NameToCertificate map if a caller supplies it.
func cloneTLS(c *tls.Config) *tls.Config {
	n := c.Clone()
	if c.RootCAs != nil {
		n.RootCAs = c.RootCAs.Clone()
	}
	if c.ClientCAs != nil {
		n.ClientCAs = c.ClientCAs.Clone()
	}
	n.NextProtos = slices.Clone(c.NextProtos)
	n.CipherSuites = slices.Clone(c.CipherSuites)
	n.CurvePreferences = slices.Clone(c.CurvePreferences)
	n.EncryptedClientHelloConfigList = bytes.Clone(c.EncryptedClientHelloConfigList)
	n.Certificates = slices.Clone(c.Certificates)
	for i := range n.Certificates {
		n.Certificates[i] = cloneCertificate(n.Certificates[i])
	}
	if c.NameToCertificate != nil {
		n.NameToCertificate = make(map[string]*tls.Certificate, len(c.NameToCertificate))
		for key, cert := range c.NameToCertificate {
			if cert != nil {
				copy := cloneCertificate(*cert)
				n.NameToCertificate[key] = &copy
			} else {
				n.NameToCertificate[key] = nil
			}
		}
	}
	return n
}

// cloneLocalAddress snapshots standard mutable address values and their IP data.
// Opaque net.Addr implementations cannot promise a snapshot and are rejected.
func cloneLocalAddress(addr net.Addr) (net.Addr, error) {
	switch a := addr.(type) {
	case nil:
		return nil, nil
	case *net.TCPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.UDPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.IPAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		n.IP = slices.Clone(a.IP)
		return &n, nil
	case *net.UnixAddr:
		if a == nil {
			return nil, broadcast.ErrInvalidOptions
		}
		n := *a
		return &n, nil
	default:
		return nil, broadcast.ErrInvalidOptions
	}
}
