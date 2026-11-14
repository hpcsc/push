package push

import "net/http"

// Cookie authenticates a request by the value of the named cookie, for pages that the server renders on the same
// site as the socket. A request without the cookie gets ErrUnauthenticated. SocketHandler accepts only a page on the
// host of the request or on Settings.OriginPatterns, so a page on another site cannot use the cookie of the user.
func Cookie(name string, verify VerifyFunc) AuthenticateFunc {
	return func(r *http.Request) (Auth, error) {
		cookie, err := r.Cookie(name)
		if err != nil || cookie.Value == "" {
			return Auth{}, ErrUnauthenticated
		}

		return verify(r.Context(), cookie.Value)
	}
}
