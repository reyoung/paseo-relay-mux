# paseo-relay-mux

让一台原版 [Paseo](https://github.com/getpaseo/paseo) daemon 同时连接多个独立的 Relay。国内、海外的客户端可以同时在线，访问同一批 Agent、工作区和终端。

```text
国内客户端 ── 国内 Relay ──┐
                           ├── paseo-relay-mux ── Paseo daemon
海外客户端 ── 海外 Relay ──┘       本机回环地址
```

mux 跟 daemon 运行在同一台机器上。它用相同的 `serverId` 向每个上游注册，给每条客户端连接分配独立的本地 ID。两端继续用 Paseo 的端到端加密，每条数据流只经过客户端选中的 Relay。

## 安装和启动

从 [Releases](https://github.com/reyoung/paseo-relay-mux/releases) 下载对应平台的压缩包，解压后运行其中的可执行文件。也可以用 Go 1.26 或更高版本安装。

```sh
go install github.com/reyoung/paseo-relay-mux@latest
```

将下面两个示例域名换成你的 Relay 地址。保持 mux 在前台运行，在另一个终端配置 daemon。

```sh
paseo-relay-mux \
  --listen 127.0.0.1:8787 \
  --upstream wss://cn-relay.example.com \
  --upstream wss://global-relay.example.com
```

- `--listen` 默认为 `127.0.0.1:8787`，只接受回环 IP 和端口。每个 mux 实例服务一台 daemon。
- 每个独立 Relay 配一个 `--upstream`，支持 `ws://` 和 `wss://`。省略路径时使用 `/ws`，指定路径时按完整路径连接。
- 两个地址应分别指向独立的 Relay。同一个后端通常只保留同一 `serverId` 的一条控制连接，重复注册会导致反复掉线。

## 配置 Paseo

把下面的 `relay` 配置合并到 daemon 使用的 `config.json` 中，默认路径为 `~/.paseo/config.json`。本地连接使用明文回环地址，配对链接使用手机和电脑可以访问的 TLS 地址。

```json
{
  "daemon": {
    "relay": {
      "enabled": true,
      "endpoint": "127.0.0.1:8787",
      "useTls": false,
      "publicEndpoint": "cn-relay.example.com:443",
      "publicUseTls": true
    }
  }
}
```

独立运行的 daemon 可用以下命令载入配置并生成国内入口的配对链接和二维码。

```sh
paseo daemon restart
paseo daemon pair
```

每个上游建立控制连接后，mux 会打印一行 `relay <host>:<port>: connected`。客户端应连接公网 Relay，`127.0.0.1:8787` 仅供同机 daemon 使用。

### 两个域名分别配对

上面的配对链接默认走国内入口。要生成海外入口的链接，在同一台机器上执行下面的命令，将最后一行换成海外 Relay 的地址。此命令适用于两个入口都用 WSS 的情况，读取 Paseo 0.22.1 和 0.23.2 的 `#offer=` 配对格式，保留 daemon 身份、公钥和安全模式。配对链接请只交给自己的设备。

```sh
paseo daemon pair --json | node -e '
const { url } = JSON.parse(require("node:fs").readFileSync(0, "utf8"))
const link = new URL(url)
const params = new URLSearchParams(link.hash.slice(1))
const offer = JSON.parse(Buffer.from(params.get("offer"), "base64url"))
offer.relay.endpoint = process.argv[1]
params.set("offer", Buffer.from(JSON.stringify(offer)).toString("base64url"))
link.hash = params.toString()
console.log(link.href)
' global-relay.example.com:443
```

### 两地共用一个配对地址

也可以让同一个公网域名按地区解析到不同的 Relay，并在两个入口配置覆盖该域名的 TLS 证书。将这个域名和端口填入 `publicEndpoint`。mux 仍使用两个各自固定的上游域名。客户端重新连接时，实际入口取决于当时的 DNS 解析结果。

## 断线与兼容性

每个上游独立保活和重连，重试间隔从 1 秒递增到最多 30 秒。某一侧控制连接断开时，mux 会撤销这一侧的连接 ID 并关闭对应数据通道。另一侧的客户端可以继续使用原连接。受影响的客户端需要重新连接，已有 WebSocket 无法跨 Relay 迁移。

支持 Paseo Relay v2 的 `role=server` 和普通 `serverId` 路由。上游需要支持独立的控制连接和数据连接。v1 单通道协议及需要额外发布凭据的 `rt-` 路由超出当前支持范围。

## 开发

```sh
go build .
go vet ./...
go test -race ./...
```

测试通过本机 WebSocket 覆盖同名连接隔离、重复通知、断线重连、升级失败重试、双向数据转发和阻塞连接清理。

[Paseo 远程访问文档](https://paseo.sh/docs/server/remote-access) · [官方 Relay](https://github.com/getpaseo/paseo-relay) · [MIT 许可证](LICENSE)
