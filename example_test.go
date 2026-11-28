package pnhttp_test

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/sevico/pnhttp"
)

func ExampleNewTransport() {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ip, _, _ := net.SplitHostPort(r.RemoteAddr)
		fmt.Fprintln(w, ip)
	}))
	defer server.Close()

	transport, err := pnhttp.NewTransport(pnhttp.Config{
		Routes: []pnhttp.Route{
			{Name: "a", SourceIP: "127.0.0.2", Weight: 2},
			{Name: "b", SourceIP: "127.0.0.3", Weight: 1},
		},
	})
	if err != nil {
		panic(err)
	}
	client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
	defer client.CloseIdleConnections()

	for range 3 {
		resp, err := client.Get(server.URL)
		if err != nil {
			panic(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil {
			panic(err)
		}
		fmt.Print(string(body))
	}
	// Output:
	// 127.0.0.2
	// 127.0.0.3
	// 127.0.0.2
}
