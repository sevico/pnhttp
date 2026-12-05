# pnHttp

English | [简体中文](README.zh-CN.md)

pnHttp is a Go library for sending HTTP and HTTPS requests over the public internet. It plugs into the standard `http.Client` and lets you choose the local source IP for calls to third-party APIs, outgoing webhooks, and downloads.

On a host with multiple internet connections, you can pin a request to one route or distribute requests across routes by weight. Each route has its own connection pool. Fallback, health checks, and DNS caching are opt-in.

## Installation

Requires Go 1.22.2 or later. Run this command in your Go module directory.

```bash
go get github.com/sevico/pnhttp
```

## Send a request from a specific source IP

Save the program below as `main.go`. Replace `192.0.2.10` with a source IP assigned to your host. The program sends a GET request, logs the HTTP status, and writes the response body to standard output. If the route goes through NAT, the remote server sees the translated address.

```bash
go run main.go 192.0.2.10 https://example.com/
```

```go
package main

import (
    "io"
    "log"
    "net/http"
    "os"
    "time"

    "github.com/sevico/pnhttp"
)

func main() {
    if len(os.Args) != 3 {
        log.Fatal("pass the local source IP followed by the target URL")
    }
    if err := get(os.Args[1], os.Args[2]); err != nil {
        log.Fatal(err)
    }
}

func get(sourceIP, url string) error {
    transport, err := pnhttp.NewTransport(pnhttp.Config{
        Routes: []pnhttp.Route{{Name: "public", SourceIP: sourceIP}},
    })
    if err != nil {
        return err
    }
    defer transport.Close()

    client := &http.Client{Transport: transport, Timeout: 10 * time.Second}
    resp, err := client.Get(url)
    if err != nil {
        return err
    }
    defer resp.Body.Close()

    log.Print(resp.Status)
    _, err = io.Copy(os.Stdout, resp.Body)
    return err
}
```

In a long-running service, create the transport and client once at startup, share the client across requests, and call `transport.Close()` at shutdown.

## Route selection and connection reuse

This example uses two internet connections, China Telecom (`ct`) and China Unicom (`un`). With both routes available, `ct` is the first choice for three out of every four weighted requests. Replace the example source and DNS addresses with your own. Set `DNSServer` to an IP and port to use a specific resolver, or omit it to use the system's DNS servers for that route.

```go
import (
    "context"
    "log"
    "net/http"
    "time"

    "github.com/sevico/pnhttp"
)

func newAPIClient() (*http.Client, error) {
    transport, err := pnhttp.NewTransport(pnhttp.Config{
        Routes: []pnhttp.Route{
            {Name: "ct", SourceIP: "192.0.2.10", Weight: 3, DNSServer: "192.0.2.53:53"},
            {Name: "un", SourceIP: "198.51.100.10", Weight: 1},
        },
        TryNextRoute:   true,
        DNSTimeout:     time.Second,
        ConnectTimeout: 2 * time.Second,
        OnAttempt: func(_ context.Context, a pnhttp.Attempt) {
            log.Printf("route=%q local=%s reused=%t fallback=%t err=%v",
                a.Route, a.LocalAddr, a.Reused, a.Fallback, a.Err)
        },
    })
    if err != nil {
        return nil, err
    }
    return &http.Client{Transport: transport, Timeout: 5 * time.Second}, nil
}
```

Calls to `client.Get` and `client.Do` use weighted selection by default. To pin a single request to `ct`, set the route in its context.

```go
req, err := http.NewRequestWithContext(pnhttp.WithRoute(ctx, "ct"), http.MethodGet, endpoint, nil)
if err != nil {
    return err
}
resp, err := client.Do(req)
if err != nil {
    return err
}
defer resp.Body.Close()
// Read resp.Body and handle resp.StatusCode.
```

pnHttp selects a route before taking a connection from that route's pool. It uses smooth weighted round robin for the first choice on each unpinned request. Pinned requests and fallback attempts do not advance the rotation. A weight of zero defaults to 1. Route names must be unique, and `NewTransport` applies the configuration at creation time.

Each configured route has its own `http.Transport`. When DNS is needed, pnHttp binds both the DNS query and the TCP connection to the route's source IP. The transport connects directly to the destination and preserves the request URL and Host header. HTTPS uses the original hostname for the TLS handshake and certificate verification, and can negotiate HTTP/2 via ALPN. The host's routing table determines which network interface carries the traffic.

To allow HTTP/1.1 connection reuse, read the response body to EOF and close it. Call `client.CloseIdleConnections()` to release idle connections across all routes. Set `DisableKeepAlives` if you need a new connection for each request.

## Fallback and timeouts

| Request mode | Attempt order |
| --- | --- |
| Pinned request | Try the named route only. Enable `FallbackToSystem` to allow one more attempt via the system route. |
| Weighted request | Try the first-choice route only by default. With `TryNextRoute`, continue from the next route in configuration order, wrapping around and trying each configured route at most once. |
| System fallback | `FallbackToSystem` is off by default. When enabled, the system route comes after all permitted configured routes and uses its own connection pool. |

pnHttp can switch routes on DNS or TCP connection errors only until the underlying transport assigns a connection to the request. After that point, even a failed redial on the same route cannot trigger cross-route fallback. TLS verification errors are returned to the caller. HTTP status codes, including 503, are returned in the response.

To retry a request with a body on another route, pnHttp needs `Request.GetBody` to reopen it. `http.NewRequest` sets this automatically for `*bytes.Buffer`, `*bytes.Reader`, and `*strings.Reader`, which makes them convenient for JSON POST requests. For other body types, you can supply `GetBody` yourself. If the body cannot be reopened, the returned error includes the original route failure.

`DNSTimeout` limits each DNS lookup. `ConnectTimeout` limits the total time spent dialing one set of candidate IPs. Each defaults to 5 seconds. A DNS refresh on the original route, connection attempts to newly resolved IPs, and cross-route fallbacks all share the request's overall deadline, set through `http.Client.Timeout` or the request context. Canceling the request stops further attempts.

## Route health and DNS caching

`Health`, `ActiveProbe`, and `DNSCache` are off by default. You can enable each one independently. This example sends an existing request `req` using two routes. The second route uses the system's DNS settings.

```go
transport, err := pnhttp.NewTransport(pnhttp.Config{
    Routes: []pnhttp.Route{
        {Name: "ct", SourceIP: "192.0.2.10", Weight: 2, DNSServer: "192.0.2.53:53"},
        {Name: "un", SourceIP: "198.51.100.10", Weight: 1},
    },
    TryNextRoute: true,
    Health: &pnhttp.HealthConfig{
        FailureThreshold: 3, FailureWindow: 30 * time.Second, Cooldown: 30 * time.Second,
    },
    ActiveProbe: &pnhttp.ProbeConfig{
        Targets: []string{"api.example.com:443"}, Interval: 30 * time.Second, Timeout: 5 * time.Second,
    },
    DNSCache: &pnhttp.DNSCacheConfig{MaxTTL: time.Minute, MaxEntries: 256},
})
if err != nil {
    return err
}
defer transport.Close()
client := &http.Client{Transport: transport, Timeout: 5 * time.Second}
resp, err := client.Do(req)
if err != nil {
    return err
}
defer resp.Body.Close()
```

### Passive health checks and recovery

With `Health: &pnhttp.HealthConfig{}`, three consecutive temporary DNS errors or TCP connection failures within 30 seconds put that route into a 30-second cooldown for the affected destination (host and port). A successful new connection clears the consecutive failure count. NXDOMAIN, TLS errors, HTTP status codes, caller cancellation, and overall request timeouts are excluded from the count.

A destination failure affects only that destination. If a separate local bind check confirms the host can no longer bind the source IP, the entire route enters cooldown immediately. Each transport tracks up to 1,024 destinations by default. Set `MaxTargets` to change the limit. At capacity, pnHttp evicts the least recently used healthy entry first. If every entry is awaiting recovery, requests to new destinations can still proceed, and pnHttp can track their failures once space becomes available.

Cooldown affects only the **first-choice route for a weighted request**.

| Situation | Behavior |
| --- | --- |
| A is cooling down and B is available | Weighted requests choose among the available routes using their original weights. A request pinned to A still tries A. |
| B was the first choice and failed to connect, and `TryNextRoute` is enabled | Try the remaining routes in configuration order, including A. A successful fallback through A leaves its cooldown in place until recovery is verified. |
| All routes are cooling down or undergoing a recovery check | By default, a weighted request returns an error you can identify with `errors.Is(err, pnhttp.ErrNoHealthyRoute)`. Enabling `FallbackToSystem` allows the request to use the system route. |
| A cooldown expires | The next time that route is selected for recovery, one check resolves the destination afresh and opens a new TCP connection from the original source IP. Success restores the original weight. Failure starts another cooldown. Other concurrent weighted requests can use the remaining routes. |

### Active probes

`ActiveProbe` accepts one or more `host:port` targets. Use `[address]:port` for IPv6 literals. Each configured route starts probing immediately and repeats every 30 seconds by default, with a 5-second timeout per target. Routes run independently and check their own targets in sequence.

A probe uses the route's source IP, bypasses pnHttp's DNS cache, opens a TCP connection, and closes it immediately. This checks network reachability, so a service that returns HTTP 503 can still pass. No health-check URL or application credentials are needed.

Enabling `ActiveProbe` alone uses the default health thresholds. Three consecutive failed probe rounds trigger cooldown by default, even when the probe interval exceeds the passive failure window. Enable `Health` as well to count connection outcomes from real requests. At shutdown, `transport.Close()` cancels the probes, waits for them to exit, and releases idle connections. To release idle connections while keeping the transport running, use `client.CloseIdleConnections()`.

### DNS caching

`DNSCache: &pnhttp.DNSCacheConfig{}` gives each configured route its own cache of positive DNS answers, whether it uses `DNSServer` or the system's DNS servers. Each cache holds 256 entries by default and evicts the least recently used entry when full. Entries keep the full set of addresses and are keyed by the DNS server and question, including the domain name and record type. Go's resolver still handles hosts files, search domains, and TCP retries after truncated UDP responses. The system fallback route uses `net.DefaultResolver`.

**Default lifetime.** An entry expires at the shortest TTL among the address records and CNAME chain in the answer, capped by `MaxTTL` (1 minute by default). A zero-TTL answer is used only for the current lookup. Hosts-file entries and IP literals follow the usual resolver behavior. Active probes and recovery checks perform fresh lookups, and their cacheable answers can serve later requests.

**When cached addresses fail.** When opening a connection, pnHttp tries the cached IPs within the TCP connect timeout. If they all fail and the request still has time, pnHttp resolves the hostname once more using the same source IP and DNS settings. It tries only IPs it has not already attempted. If no new IPs are available or the new attempts fail, the configured fallback policy applies. Concurrent failures on the same route, hostname, and cached answer share one refresh.

If the first lookup already queried DNS, or the host cannot bind the source IP, a connection failure goes directly to the configured fallback policy. TLS errors, HTTP statuses such as 503, and read or write errors after sending the request do not trigger a DNS refresh.

**Longer address reuse.** Set `MaxAddressAge` in the configuration passed to `NewTransport` if your application can tolerate a delay in picking up DNS changes. For example, to allow new connections to use an address for up to 5 minutes after the last valid DNS answer, use the following setting.

```go
cfg.DNSCache = &pnhttp.DNSCacheConfig{MaxAddressAge: 5 * time.Minute}
```

A positive `MaxAddressAge` overrides both the DNS TTL and `MaxTTL`. The lifetime starts when pnHttp receives the DNS answer. Cache hits and successful HTTP requests do not extend it. After expiry, the next new connection requires a fresh lookup. Existing pooled connections can still be reused. A zero `MaxAddressAge` follows the default TTL policy. `NewTransport` rejects negative values.

In either mode, a fresh answer reporting NXDOMAIN, no addresses for the requested record type, or a zero TTL clears the old entry. A temporary DNS error leaves the original expiry in place.

## Inspect route attempts

`Config.OnAttempt` runs synchronously after each route attempt returns response headers or an error. Concurrent requests can invoke the callback at the same time. `Attempt.Route` is the configured route name, or an empty string for the system route. `Fallback` identifies a fallback attempt and `Reused` indicates connection reuse. `LocalAddr` and `RemoteAddr` report the endpoints of the assigned connection. They are empty if dialing fails before a connection is assigned. `Err` carries the underlying error.

## Local development and testing

To use a local checkout in a sibling directory named `../pnHttp`, import `github.com/sevico/pnhttp` as usual and run these commands in the consuming module.

```bash
go mod edit -require=github.com/sevico/pnhttp@v0.0.0 -replace=github.com/sevico/pnhttp=../pnHttp
go mod tidy
```

Run the following commands from the pnHttp checkout. The tests use local DNS, HTTP, and HTTPS servers to observe the actual source IP. The Linux loopback examples use `127.0.0.2` and `127.0.0.3`. See the [runnable Go example](example_test.go).

```bash
go test -run '^ExampleNewTransport$' -v
go test -race ./...
```
