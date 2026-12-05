"""窄带网关:FastAPI 监看页 + 单上游 CoAP Observe 订阅管理。

约束与行为:
  * 网关只容纳一条上游订阅;监看同一探头的多个窗口共享它。
  * 还有窗口在看时,拒绝监看另一探头的请求并提示占用。
  * 最后一路停看后,订阅最多保留 IDLE_TIMEOUT 秒(默认 3s)即注销。
  * 空闲保留期间有人要看另一探头:先退掉空闲订阅,再建立新订阅。
  * 重新订阅后只用新订阅的通知更新温度(按订阅代数 gen 防旧通知串扰)。
  * 注销按 RFC 7641 发送带原 token 的 Observe=1 GET,探头端立刻释放订阅。
"""
import asyncio
import contextlib
import json
import logging
import os
import time
from contextlib import asynccontextmanager

import aiocoap
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(name)s %(levelname)s %(message)s")
logging.getLogger("aiocoap").setLevel(logging.WARNING)
log = logging.getLogger("gateway")

IDLE_TIMEOUT = float(os.environ.get("IDLE_TIMEOUT", "3.0"))
UPSTREAM_TIMEOUT = float(os.environ.get("UPSTREAM_TIMEOUT", "5.0"))
CONTENT_FORMAT_JSON = 50

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")


def parse_probes() -> dict:
    """PROBES="probe1=host:5683;probe2=host:5683" """
    raw = os.environ.get("PROBES", "probe1=127.0.0.1:5683;probe2=127.0.0.1:5684")
    probes = {}
    for part in raw.split(";"):
        part = part.strip()
        if not part:
            continue
        name, addr = part.split("=", 1)
        probes[name.strip()] = addr.strip()
    return probes


PROBES = parse_probes()


class Watcher:
    """一个监看窗口(一条 WebSocket 连接)。"""

    _next_id = 1

    def __init__(self, ws: WebSocket):
        self.ws = ws
        self.id = Watcher._next_id
        Watcher._next_id += 1

    async def send(self, obj: dict):
        await self.ws.send_json(obj)


class Subscription:
    """一条上游 CoAP Observe 订阅。"""

    def __init__(self, manager: "SubscriptionManager", probe: str, gen: int):
        self.manager = manager
        self.probe = probe
        self.gen = gen
        self.uri = f"coap://{manager.probes[probe]}/temperature"
        self.request_message = None
        self.request = None
        self.task = None

    async def start(self):
        msg = aiocoap.Message(code=aiocoap.GET, uri=self.uri, observe=0)
        self.request_message = msg
        self.request = self.manager.coap.request(msg)
        first = await asyncio.wait_for(self.request.response, timeout=UPSTREAM_TIMEOUT)
        self.manager.on_notification(self, first)
        self.task = asyncio.create_task(self._run(),
                                        name=f"observe-{self.probe}-gen{self.gen}")

    async def _run(self):
        try:
            async for response in self.request.observation:
                self.manager.on_notification(self, response)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # 上游异常结束
            log.warning("observation gen %d ended with %r", self.gen, exc)
            self.manager.on_upstream_lost(self)

    async def stop(self):
        # 1) 本地停止消费
        obs = self.request.observation if self.request is not None else None
        if obs is not None and not obs.cancelled:
            try:
                obs.cancel()
            except Exception:
                log.exception("local observation cancel failed (gen %d)", self.gen)
        if self.task is not None and self.task is not asyncio.current_task():
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task
        # 2) 线上注销:带原 token 的 Observe=1 GET(RFC 7641)
        await self._send_deregistration()

    async def _send_deregistration(self):
        msg = self.request_message
        if msg is None or msg.token is None:
            return
        try:
            dereg = aiocoap.Message(code=aiocoap.GET, uri=self.uri, observe=1)
            dereg.token = msg.token  # 同一 token,探头端据此释放订阅
            ri = await self.manager.coap.find_remote_and_interface(dereg)
            ri.token_interface.send_message(
                dereg,
                lambda: log.warning("deregistration send failed (gen %d)", self.gen))
            log.info("deregistration sent for %s (gen %d, token %s)",
                     self.probe, self.gen, msg.token.hex())
        except Exception:
            log.exception("failed to send deregistration (gen %d)", self.gen)


class SubscriptionManager:
    """管理唯一一条上游订阅及所有监看窗口。"""

    def __init__(self, probes: dict):
        self.probes = probes
        self.coap = None
        self.clients = set()    # 所有已连接窗口
        self.watchers = set()   # 正在监看的窗口(必然都看同一探头)
        self.current = None     # 当前 Subscription 或 None
        self.lock = asyncio.Lock()
        self.idle_handle = None
        self.idle_deadline = None
        self.gen = 0            # 订阅代数,每次建立 +1
        self.seq = 0            # 通知序号
        self.last_payload = None

    async def setup(self):
        # 仅 UDP(窄带),不走 TCP/TLS/WS 传输
        self.coap = await aiocoap.Context.create_client_context(transports=["udp6"])

    async def close(self):
        async with self.lock:
            await self._teardown_locked()
        if self.coap is not None:
            await self.coap.shutdown()

    # ---------- 状态快照 ----------
    def snapshot(self) -> dict:
        return {
            "subscription": None if self.current is None else {
                "probe": self.current.probe,
                "gen": self.current.gen,
            },
            "watchers": len(self.watchers),
            "clients": len(self.clients),
            "idle_in": None if self.idle_deadline is None
                       else max(0.0, self.idle_deadline - time.monotonic()),
            "idle_timeout": IDLE_TIMEOUT,
            "probes": sorted(self.probes),
        }

    async def _broadcast_status(self):
        msg = {"type": "status", "gateway": self.snapshot()}
        for c in list(self.clients):
            await self._safe_send(c, msg)

    async def _safe_send(self, watcher: Watcher, msg: dict):
        try:
            await watcher.send(msg)
        except Exception:
            pass

    # ---------- 订阅生命周期(均需持锁调用) ----------
    async def _create_subscription_locked(self, probe: str) -> Subscription:
        self.gen += 1
        sub = Subscription(self, probe, self.gen)
        # 先就位再取首响应:首条通知也属于本订阅,不应被当作旧订阅通知丢弃
        self.current = sub
        try:
            await sub.start()
        except Exception:
            self.current = None
            raise
        log.info("subscribed to %s (gen %d)", probe, sub.gen)
        return sub

    async def _teardown_locked(self):
        self._cancel_idle_locked()
        if self.current is not None:
            sub = self.current
            self.current = None
            self.last_payload = None
            await sub.stop()
            log.info("subscription to %s (gen %d) torn down", sub.probe, sub.gen)

    def _cancel_idle_locked(self):
        if self.idle_handle is not None:
            self.idle_handle.cancel()
            self.idle_handle = None
        self.idle_deadline = None

    def _schedule_idle_locked(self):
        self._cancel_idle_locked()
        self.idle_deadline = time.monotonic() + IDLE_TIMEOUT
        loop = asyncio.get_running_loop()
        self.idle_handle = loop.call_later(
            IDLE_TIMEOUT, lambda: asyncio.ensure_future(self._idle_expired()))
        log.info("no watchers left; subscription kept for at most %.1fs", IDLE_TIMEOUT)

    async def _idle_expired(self):
        async with self.lock:
            if self.watchers or self.current is None:
                return
            log.info("idle timeout reached, tearing down subscription")
            await self._teardown_locked()
            await self._broadcast_status()

    # ---------- 窗口动作 ----------
    async def connect(self, watcher: Watcher):
        async with self.lock:
            self.clients.add(watcher)
            await watcher.send({"type": "status", "gateway": self.snapshot()})

    async def disconnect(self, watcher: Watcher):
        async with self.lock:
            self.clients.discard(watcher)
            if watcher in self.watchers:
                self.watchers.discard(watcher)
                log.info("watcher %d disconnected (%d left)", watcher.id, len(self.watchers))
                if not self.watchers and self.current is not None:
                    self._schedule_idle_locked()
                await self._broadcast_status()

    async def start(self, watcher: Watcher, probe: str):
        if probe not in self.probes:
            await watcher.send({"type": "error", "reason": "bad_probe",
                                "message": f"未知探头 {probe!r}"})
            return
        async with self.lock:
            if watcher in self.watchers:
                await watcher.send({"type": "error", "reason": "already",
                                    "message": "本窗口已在监看中,请先停止"})
                return
            if self.current is not None and self.current.probe != probe:
                if self.watchers:
                    # 还有窗口在看 → 拒绝并提示占用
                    await watcher.send({
                        "type": "error", "reason": "busy",
                        "message": f"网关被占用:{len(self.watchers)} 个窗口正在监看 "
                                   f"{self.current.probe},请等其停止后再试"})
                    return
                # 空闲保留中的订阅属于另一探头 → 先退掉再接
                log.info("dropping idle subscription to %s for new request %s",
                         self.current.probe, probe)
                await self._teardown_locked()
            if self.current is None:
                try:
                    await self._create_subscription_locked(probe)
                except Exception as exc:
                    log.exception("subscribe to %s failed", probe)
                    await watcher.send({"type": "error", "reason": "upstream",
                                        "message": f"订阅 {probe} 失败:{exc}"})
                    return
            self._cancel_idle_locked()
            self.watchers.add(watcher)
            await watcher.send({"type": "started", "probe": probe,
                                "gen": self.current.gen})
            if self.last_payload is not None:
                await watcher.send(self.last_payload)
            await self._broadcast_status()

    async def stop(self, watcher: Watcher):
        async with self.lock:
            if watcher not in self.watchers:
                await watcher.send({"type": "error", "reason": "not_watching",
                                    "message": "本窗口当前未在监看"})
                return
            self.watchers.discard(watcher)
            await watcher.send({"type": "stopped"})
            log.info("watcher %d stopped (%d left)", watcher.id, len(self.watchers))
            if not self.watchers and self.current is not None:
                self._schedule_idle_locked()
            await self._broadcast_status()

    # ---------- 通知处理 ----------
    def on_notification(self, sub: Subscription, response):
        if sub is not self.current:
            # 旧订阅的迟到通知:一律丢弃,只用当前订阅的通知
            log.info("dropping stale notification from gen %d (current: %s)",
                     sub.gen, None if self.current is None else self.current.gen)
            return
        try:
            data = json.loads(response.payload.decode())
        except (ValueError, UnicodeDecodeError):
            return
        self.seq += 1
        msg = {"type": "temperature", "probe": sub.probe, "gen": sub.gen,
               "seq": self.seq, "temperature": data.get("temperature"),
               "ts": data.get("ts"), "received_at": time.time()}
        self.last_payload = msg
        for w in list(self.watchers):
            asyncio.ensure_future(self._safe_send(w, msg))

    def on_upstream_lost(self, sub: Subscription):
        if sub is self.current:
            asyncio.ensure_future(self._handle_upstream_lost(sub))

    async def _handle_upstream_lost(self, sub: Subscription):
        async with self.lock:
            if sub is not self.current:
                return
            await self._teardown_locked()
            for w in list(self.watchers):
                await self._safe_send(w, {
                    "type": "error", "reason": "upstream_lost",
                    "message": "上游订阅中断,请重新开始监看"})
            self.watchers.clear()
            await self._broadcast_status()


manager = SubscriptionManager(PROBES)


@asynccontextmanager
async def lifespan(app: FastAPI):
    await manager.setup()
    log.info("gateway up; probes=%s idle_timeout=%.1fs", PROBES, IDLE_TIMEOUT)
    yield
    await manager.close()


app = FastAPI(title="窄带网关温度监看", lifespan=lifespan)


@app.get("/")
async def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    await ws.accept()
    watcher = Watcher(ws)
    await manager.connect(watcher)
    try:
        while True:
            msg = await ws.receive_json()
            action = msg.get("action")
            if action == "start":
                await manager.start(watcher, str(msg.get("probe", "")))
            elif action == "stop":
                await manager.stop(watcher)
    except WebSocketDisconnect:
        pass
    except Exception:
        log.exception("websocket error")
    finally:
        await manager.disconnect(watcher)


class ControlBody(BaseModel):
    probe: str
    temperature: float | None = None
    delay_next: float | None = None


@app.post("/api/control")
async def api_control(body: ControlBody):
    """网页改样例温度 / 预置一次性通知延迟,网关经 CoAP 转发给探头。"""
    if body.probe not in PROBES:
        raise HTTPException(status_code=404, detail=f"unknown probe {body.probe}")
    payload = {}
    if body.temperature is not None:
        payload["temperature"] = body.temperature
    if body.delay_next is not None:
        payload["delay_next"] = body.delay_next
    if not payload:
        raise HTTPException(status_code=400, detail="nothing to set")
    msg = aiocoap.Message(code=aiocoap.POST,
                          uri=f"coap://{PROBES[body.probe]}/control",
                          payload=json.dumps(payload).encode())
    msg.opt.content_format = CONTENT_FORMAT_JSON
    try:
        resp = await asyncio.wait_for(manager.coap.request(msg).response,
                                      timeout=UPSTREAM_TIMEOUT)
    except asyncio.TimeoutError:
        raise HTTPException(status_code=504, detail="probe timeout")
    return {"ok": True, "code": str(resp.code),
            "payload": resp.payload.decode(errors="replace")}


@app.get("/api/stats")
async def api_stats():
    """网关状态 + 两个探头侧的订阅统计。"""
    result = {"gateway": manager.snapshot(), "probes": {}}

    async def fetch(name, addr):
        try:
            msg = aiocoap.Message(code=aiocoap.GET, uri=f"coap://{addr}/stats")
            resp = await asyncio.wait_for(manager.coap.request(msg).response,
                                          timeout=3)
            return name, json.loads(resp.payload.decode())
        except Exception as exc:
            return name, {"error": str(exc)}

    pairs = await asyncio.gather(*(fetch(n, a) for n, a in PROBES.items()))
    for name, data in pairs:
        result["probes"][name] = data
    return result
