# pnHttp

pnHttp 是一个面向公网环境的 Go HTTP 客户端库。调用第三方 API、发送 Webhook 或下载公网资源时，你可以指定请求使用的本机源 IP，然后照常用标准库的 `http.Client` 发送 HTTP 或 HTTPS 请求。

服务器有多个公网出口时，可以为单次请求指定线路，也可以让请求按权重分配到各个出口。每个出口独立复用连接，业务可按需开启故障回退、健康探测和 DNS 缓存。

## 安装

使用 Go 1.22.2 或更高版本，在调用方模块目录执行以下命令。

```bash
go get github.com/sevico/pnhttp
```

## 发送第一个公网请求

将下面的程序保存为 `main.go`，把命令中的 `192.0.2.10` 换成本机用于出网的网卡地址。程序会向目标 URL 发送 GET 请求，打印 HTTP 状态并输出响应体。若经过 NAT，公网服务看到的是 NAT 转换后的地址。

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
        log.Fatal("请依次传入本机源 IP 和目标 URL")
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

在常驻服务中，启动时创建一次 `transport` 和 `client`，后续请求共用该客户端，退出时再调用 `transport.Close()`。

## 多出口选线与连接复用

以下配置适用于同时有电信和联通出口的主机。两条线路都可用时，首选出口按 3∶1 分配。请将源 IP 和 DNS 地址换成本机的线路配置。省略 `DNSServer` 时，该线路使用系统配置的 DNS 服务器。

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

普通 `client.Get` 或 `client.Do` 按权重选线。单次请求可以通过上下文固定线路。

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
// 读取 resp.Body 并处理 resp.StatusCode。
```

每次 HTTP 事务先选择出口，再从该出口的连接池取得连接。加权模式使用平滑加权轮询，权重作用于首选请求次数。固定线路请求和回退尝试独立于权重计数。零权重取默认值 1。配置在创建时生效，线路名须唯一。

每条配置线路使用独立的 `http.Transport`。需要查询 DNS 时，解析器绑定线路源 IP 发起查询，再用同一源 IP 建立 TCP 连接。请求保留原 URL 和 Host，HTTPS 按原域名进行 TLS 握手和证书校验，可通过 ALPN 协商 HTTP/2。传输器直接连接目标服务器。主机路由表决定绑定源 IP 后数据包经过的网卡。

读取响应体至 EOF 并关闭可帮助 HTTP/1.1 连接复用。调用 `client.CloseIdleConnections()` 可释放各出口的空闲连接。`DisableKeepAlives` 可为需要短连接的客户端开启。

## 回退与超时

| 请求方式 | 尝试顺序 |
| --- | --- |
| 固定线路 | 只尝试指定线路。显式开启 `FallbackToSystem` 后可再尝试系统默认路由。 |
| 加权请求 | 默认只尝试首选线路。开启 `TryNextRoute` 后，从首选线路的下一项起，按配置顺序循环，每条线路最多尝试一次。 |
| 系统回退 | `FallbackToSystem` 默认关闭，开启时排在已允许的配置线路之后，使用独立的连接池。 |

跨线路回退只处理取得可用连接之前的 DNS 或 TCP 建连错误。TLS 校验错误直接返回，HTTP 状态码交给调用方处理。一旦底层已为请求分配连接，pnHttp 就停止跨线路重试，即使标准库随后在同一线路重新拨号并失败。

带请求体的调用需要 `Request.GetBody` 才能在下一条线路重建请求体。`http.NewRequest` 会为 `*bytes.Buffer`、`*bytes.Reader` 和 `*strings.Reader` 自动设置该函数，适合普通 JSON POST。其他请求体可由调用方提供 `GetBody`。请求体无法重建时，返回包含原线路失败原因的错误。

`DNSTimeout` 和 `ConnectTimeout` 分别约束单条线路的解析和 TCP 建连，默认各 5 秒。请求总预算由 `http.Client.Timeout` 或请求上下文截止时间控制，所有线路共享剩余时间。取消请求会停止后续尝试。

## 出口健康管理与 DNS 缓存

`Health`、`ActiveProbe`、`DNSCache` 均默认关闭，可按需单独开启。下面的配置使用两条线路发送已构造好的请求 `req`，第二条线路沿用系统 DNS 配置。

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

### 被动检测、摘除和恢复

`Health: &pnhttp.HealthConfig{}` 使用默认策略。同一出口到同一目标（主机名和端口）在 30 秒内连续出现 3 次临时 DNS 错误或 TCP 建连失败，就冷却 30 秒。新的成功建连样本会清除连续失败计数。NXDOMAIN、TLS 错误、HTTP 状态码、调用方取消及总超时均不计入失败。单个目标的失败只影响该目标。若额外的本地绑定检查确认源 IP 已不可绑定，整条线路立即进入冷却。每个 Transport 默认最多跟踪 1024 个目标，可通过 `MaxTargets` 调整。达到上限时优先淘汰最久未使用的健康记录。若槽位都在等待恢复，新目标仍可发起请求，待有空位时再记录其失败。

冷却只筛选加权请求的**首选出口**。

| 情形 | 请求行为 |
| --- | --- |
| A 冷却，B 可用 | 在可用出口中按原权重选择首选，固定 A 的请求仍实际尝试 A。 |
| 首选 B 建连失败，已开启 `TryNextRoute` | 按配置顺序尝试其余出口，包括冷却中的 A。A 本次成功后仍等待恢复验证。 |
| 所有出口都在冷却或正接受恢复验证 | 默认返回可用 `errors.Is(err, pnhttp.ErrNoHealthyRoute)` 判别的错误。开启 `FallbackToSystem` 时才使用系统默认路由。 |
| 冷却到期 | 该路径被选中时只放行一次恢复验证，用原出口重新解析并新建 TCP 连接。成功后恢复原权重，失败后重新冷却。其他并发加权请求可选其余出口。 |

### 主动探测

`ActiveProbe` 接受一个或多个 `host:port` 目标，IPv6 使用 `[地址]:端口`。创建 Transport 后立即按各配置线路探测一轮，此后默认每 30 秒检查，单个目标限时 5 秒。每条线路独立运行，同一线路内串行检查目标。探测直接绑定该线路源 IP，绕过 pnHttp 的 DNS 缓存，建立 TCP 连接后立即关闭。收到 HTTP 503 的服务仍可能网络可达。探测本身只建立 TCP 连接，因而无需健康检查 URL 或业务凭证。

单独配置 `ActiveProbe` 时使用默认健康阈值，以探测结果判断状态。主动探测按连续失败的轮数计数，默认 3 轮，即使探测间隔长于被动检测窗口也能触发摘除。加上 `Health` 后也采纳真实请求的建连结果。使用完毕调用 `transport.Close()`，它会取消并等待后台探测退出、释放空闲连接。只有释放空闲连接的需求时可继续使用 `client.CloseIdleConnections()`。

### DNS 缓存

`DNSCache: &pnhttp.DNSCacheConfig{}` 为每条配置线路启用独立的正向缓存，默认每条 256 项，按最近使用淘汰。显式指定 DNS 和沿用系统 DNS 服务器的线路都适用。缓存按实际 DNS 服务器和查询区分域名与记录类型，保留完整地址集合。Go 解析器仍负责 hosts、搜索域及 UDP 截断后的 TCP 重查。系统回退使用 `net.DefaultResolver`。

有效期取应答中地址记录、CNAME 链的最短 TTL 与 `MaxTTL` 的较小值，默认上限 1 分钟。TTL 为零只用于当次，失败结果不缓存。hosts 和目标 IP 字面量沿用原解析路径。过期后的下一次查询会重新解析，已有 HTTP 连接可继续复用。主动探测和冷却后的恢复验证都会发起新的解析，取得的有效 DNS 应答可供之后的业务请求复用。

## 观察实际出口

`Config.OnAttempt` 在每次线路尝试返回响应头或错误后同步调用，同一客户端的并发请求可同时进入回调。`Attempt.Route` 是线路名，空串表示系统路由。`Fallback` 表示本次属于回退，`Reused` 表示连接复用。`LocalAddr` 和 `RemoteAddr` 取自实际分配的连接，建连阶段失败时为空。`Err` 保留底层错误。

## 本地验证

使用相邻目录 `../pnHttp` 中的本地源码时，在调用方代码中导入 `"github.com/sevico/pnhttp"`，然后在调用方模块目录执行以下命令。

```bash
go mod edit -require=github.com/sevico/pnhttp@v0.0.0 -replace=github.com/sevico/pnhttp=../pnHttp
go mod tidy
```

测试通过本地 DNS、HTTP 和 HTTPS 服务观察真实源 IP。Linux 回环示例使用 `127.0.0.2` 和 `127.0.0.3`。 [可运行示例](example_test.go)

```bash
go test -run '^ExampleNewTransport$' -v
go test -race ./...
```
