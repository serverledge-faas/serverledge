package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/serverledge-faas/serverledge/internal/scheduling"
)

func TestOffloadingAPI(t *testing.T) {
	e := echo.New()
	e.GET("/offloading/probabilities", GetOffloadingProbabilities)
	e.PUT("/offloading/probabilities", SetOffloadingProbabilities)
	e.GET("/offloading/observations", GetOffloadingObservations)
	check := func(method, url, body string, status int, contains string) {
		t.Helper()
		w := httptest.NewRecorder()
		e.ServeHTTP(w, httptest.NewRequest(method, url, strings.NewReader(body)))
		if w.Code != status || !strings.Contains(w.Body.String(), contains) {
			t.Errorf("%s %s %s: %d %s, want %d and %q", method, url, body, w.Code, w.Body, status, contains)
		}
	}
	const shares, observations = "/offloading/probabilities", "/offloading/observations"

	if !scheduling.SharesEnabled() { // another policy; not when the test is repeated
		check("GET", shares, "", http.StatusNotFound, "")
		check("PUT", shares, `{"shares": []}`, http.StatusNotFound, "")
		check("GET", observations, "", http.StatusNotFound, "")
	}

	(&scheduling.ProbabilisticPolicy{}).Init()
	defer scheduling.EnableObservations(0)
	check("GET", shares, "", http.StatusOK, `"shares":[],"ttl":0`)
	check("PUT", shares, `{"shares": [{"function": "f", "local": 0.25, "cloud": 0.75}]}`, http.StatusOK, `"local":0.25`)
	check("PUT", shares, `{"shares": [{"function": "f", "local": 2}]}`, http.StatusBadRequest, "function f")
	check("PUT", shares, `{"shares": [{"function": "f", "class": 1, "local": 2}]}`, http.StatusBadRequest, "function f, class 1")
	check("PUT", shares, `{"shares": [{"function": "f", "priority": 1, "local": 1}]}`, http.StatusBadRequest, "priority")
	check("PUT", shares, `{"shares": [{"function": "f", "local": 0.6, "edge": 0.6}]}`, http.StatusBadRequest, "edge (0.6)")
	check("PUT", shares, `{`, http.StatusBadRequest, "")
	check("GET", shares, "", http.StatusOK, `"cloud":0.75`) // the errors changed nothing
	check("PUT", shares, `{"shares": [{"function": "f", "class": 0, "local": 1}, {"function": "f", "cloud": 1}]}`,
		http.StatusOK, `"class":0`)
	check("GET", observations+"?since=3", "", http.StatusOK, `"arrivals":[],"completions":[]`)
	check("GET", observations+"?since=-1", "", http.StatusBadRequest, "")
}
