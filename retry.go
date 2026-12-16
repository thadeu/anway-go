package anway

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/rand/v2"
	"strings"
	"time"
)

const (
	defaultKeepAlive        = 15 * time.Second
	defaultIdleTimeout      = 30 * time.Second
	defaultReconnectTimeout = 30 * time.Second
	keepAliveProbes         = 4
	staleAttempts           = 3
	backoffBase             = 100 * time.Millisecond
	backoffLimit            = 5 * time.Second
)

// isConnectionError reports an error of the connection, not a reply of the
// server. A new connection can fix it, so the call sends the command again.
// A bad certificate is a setup error, and a new connection does not fix it.
func isConnectionError(err error) bool {
	var broken *transportError

	if !errors.As(err, &broken) {
		return false
	}

	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	var hostname x509.HostnameError
	var verify *tls.CertificateVerificationError

	return !errors.As(err, &unknown) && !errors.As(err, &invalid) && !errors.As(err, &hostname) && !errors.As(err, &verify)
}

// isDuplicateJob reports the reply of the server for a jid that it already
// has. After a lost connection, it means that the first send got in.
func isDuplicateJob(err error) bool {
	var reply *ServerError

	return errors.As(err, &reply) && strings.Contains(reply.Message, duplicateReason)
}

// backoff is the pause before retry n (from 0): it doubles from base up to
// limit, and a random jitter takes up to half of it, so many clients do not
// reconnect at the same moment.
func backoff(n int, base, limit time.Duration) time.Duration {
	pause := limit

	if n < 30 {
		pause = min(base<<n, limit)
	}

	return pause/2 + rand.N(pause/2+1)
}

// sleepContext waits for the duration. It returns false when ctx ends or
// done closes first.
func sleepContext(ctx context.Context, done <-chan struct{}, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	case <-done:
		return false
	}
}
