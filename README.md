# 窄带网关温度监看演示

几个班组共用一台窄带网关查看两个样例探头的温度。网关(FastAPI)提供监看网页,
与探头之间通过 **UDP 上的 CoAP Observe** 交换报文;网关只容纳**一条上游订阅**,
监看同一探头的多个浏览器窗口共享它。

## 架构

```
浏览器窗口 ×N ──WebSocket/HTTP──▶ 网关 gateway(FastAPI + aiocoap 客户端)
                                     │  CoAP Observe(UDP, 仅一条订阅)
                                     ▼
                       探头 probe1 / probe2(aiocoap 服务器, UDP 5683)
```

- `gateway/` — FastAPI 应用:监看页、WebSocket 推送、单订阅管理器、控制与统计接口
- `probe/` — 样例探头:CoAP 服务器,资源 `GET /temperature`(可 Observe)、
  `POST /control`(改温度/预置一次性延迟)、`GET /stats`(订阅统计)
- `tests/selftest.py` — 端到端自测(20 项断言)
- `docker-compose.yml` — 一键启动 gateway + probe1 + probe2

## 行为规则(已实现)

1. 窗口可选择探头、开始/停止监看;同探头窗口共享唯一上游订阅(探头侧在用数保持 1)。
2. 还有窗口在看时,监看另一探头的请求被拒绝,页面提示“占用”。
3. 停掉一路不影响其余窗口;最后一路停看后订阅最多保留 **3 秒**(`IDLE_TIMEOUT`)。
4. 空闲保留期间有人要看另一探头:先退掉空闲订阅(RFC 7641 注销),再建立新订阅。
5. 网页可改样例温度、延迟一条通知(一次性),并查看探头侧在用订阅数与累计建立次数。
6. 重新订阅后只用新订阅的通知更新温度:每次订阅分配递增“代数 gen”,
   旧订阅的迟到通知一律丢弃;注销按 RFC 7641 用原 token 发 `Observe=1` 的 GET,
   探头端立即释放订阅。

## 启动(Docker Compose)

```bash
docker compose up --build
# 打开 http://localhost:8000 ,多开几个标签页即模拟多个班组窗口
```

演示建议:
- 两个窗口同时监看 probe1 → 统计页里 probe1 在用订阅数始终为 1;
- 第三个窗口改选 probe2 → 收到“占用”提示;
- 全部停止后 3 秒内订阅保留(页面有倒计时),随后探头侧在用数归零;
- 用“探头控制”改温度、设延迟,观察通知流与累计建立次数增长。

## 无 Docker 本地运行

```bash
python3 -m pip install -r gateway/requirements.txt -r probe/requirements.txt
./scripts/run_local.sh        # 前台启动 2 探头 + 网关,Ctrl-C 全部结束
# 打开 http://127.0.0.1:8000
```

## 自测

先让网关与两个探头处于运行状态(compose 或 run_local.sh),然后:

```bash
python3 -m pip install -r tests/requirements.txt
python3 tests/selftest.py
```

覆盖:共享订阅、占用拒绝、停一路不影响其余、3 秒空闲注销、先退后接、
延迟通知、重新订阅代数隔离、探头侧统计归零等 20 项断言。

## 环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PROBES` | `probe1=…;probe2=…` | 网关侧探头地址表(`名称=host:port`) |
| `IDLE_TIMEOUT` | `3` | 最后一路停看后订阅保留秒数 |
| `PROBE_NAME` / `INITIAL_TEMP` / `COAP_PORT` | `probe` / `20.0` / `5683` | 探头名称、初始温度、UDP 端口 |

## 已知限制

- 订阅建立期间会短暂持有管理器锁(上限 `UPSTREAM_TIMEOUT` 5s),并发窗口会排队;本地演示无感。
- 上游订阅异常中断时,网关通知各窗口“请重新开始监看”,不自动重连。
- 探头统计进程内存保存,重启归零。
