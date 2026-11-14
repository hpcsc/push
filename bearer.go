package push

import (
	"encoding/base64"
	"net/http"
	"strings"
)

// a browser cannot set the Authorization header on a WebSocket handshake, so the browser client offers the token as a protocol
const bearerProtocolPrefix = "bearer."

// Bearer authenticates a request by its bearer token, for an API. The browser client offers the token in the
// protocols of the handshake as bearer.<the token in base64url, with no padding>. Another client can send an
// Authorization header instead. A request without a token gets ErrUnauthenticated.
func Bearer(verify VerifyFunc) AuthenticateFunc {
	return func(r *http.Request) (Auth, error) {
		token, ok := bearerToken(r)
		if !ok {
			return Auth{}, ErrUnauthenticated
		}

		return verify(r.Context(), token)
	}
}

func bearerToken(r *http.Request) (string, bool) {
	scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
	if ok && strings.EqualFold(scheme, "Bearer") && token != "" {
		return token, true
	}

	for _, value := range r.Header.Values("Sec-WebSocket-Protocol") {
		for protocol := range strings.SplitSeq(value, ",") {
			encoded, ok := strings.CutPrefix(strings.TrimSpace(protocol), bearerProtocolPrefix)
			if !ok {
				continue
			}

			decoded, err := base64.RawURLEncoding.DecodeString(encoded)
			if err != nil || len(decoded) == 0 {
				return "", false
			}
			return string(decoded), true
		}
	}

	return "", false
}
