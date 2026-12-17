package server

import (
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
)

// sameOrigin refuses writes another site could make the browser send. A form
// or an image on any page can POST or GET to the console with the user's
// cookies and network access; it cannot set a JSON content type without a
// CORS preflight, which the console answers only for allowed origins, and
// the browser marks it as cross-site.
//
// Writes must therefore be same-origin (Sec-Fetch-Site, or Origin matching
// Host for browsers without it) or from an origin server.cors allows and,
// when they carry a body, JSON. Requests without either header (curl,
// scripts) are not from a browser and pass.
func sameOrigin(allowed originMatcher) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodOptions {
				next.ServeHTTP(w, r)

				return
			}

			if crossSite(r) && !allowed.match(r.Header.Get("Origin")) {
				writeJSONError(w, http.StatusForbidden, "cross-site request refused")

				return
			}

			if r.ContentLength != 0 || r.Header.Get("Content-Type") != "" {
				mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
				if mt != "application/json" {
					writeJSONError(w, http.StatusUnsupportedMediaType, "request body must be application/json")

					return
				}
			}

			next.ServeHTTP(w, r)
		})
	}
}

func crossSite(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "same-origin", "none":
		return false
	case "":
	default:
		return true
	}

	origin := r.Header.Get("Origin")
	if origin == "" {
		return false
	}

	u, err := url.Parse(origin)
	if err != nil {
		return true
	}

	return !strings.EqualFold(u.Host, r.Host)
}

// originMatcher matches origins the way ada's CORS middleware does: exactly,
// "*" for any, or a pattern where * is any run of characters and ? one.
// The checks that refuse requests must agree with the headers that allow
// them, or a pattern would pass the preflight and fail the request.
type originMatcher struct {
	any      bool
	exact    []string
	patterns []*regexp.Regexp
}

func newOriginMatcher(origins []string) originMatcher {
	var m originMatcher

	for _, o := range origins {
		switch {
		case o == "*":
			m.any = true
		case strings.ContainsAny(o, "*?"):
			p := regexp.QuoteMeta(o)
			p = strings.ReplaceAll(p, `\*`, ".*")
			p = strings.ReplaceAll(p, `\?`, ".")
			m.patterns = append(m.patterns, regexp.MustCompile("^"+p+"$"))
		default:
			m.exact = append(m.exact, o)
		}
	}

	return m
}

func (m originMatcher) match(origin string) bool {
	if origin == "" {
		return false
	}

	if m.any || slices.Contains(m.exact, origin) {
		return true
	}

	if !strings.Contains(origin, "://") {
		return false
	}

	for _, re := range m.patterns {
		if re.MatchString(origin) {
			return true
		}
	}

	return false
}
