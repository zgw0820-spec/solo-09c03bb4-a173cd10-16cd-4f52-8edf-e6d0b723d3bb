"""窄带网关:FastAPI 监看页 + 单上游 CoAP Observe 订阅管理。

约束与行为:
  * 网关只容纳一条上游订阅;监看同一探头的多个窗口共享它。
  * 还有窗口在看时,拒绝监看另一探头的请求并提示占用。
  * 最后一路停看后,订阅最多保留 IDLE_TIMEOUT 秒(默认 3s),随后发起注销。
  * 换看/空闲都先注销旧订阅:按 RFC 7641 用原 token 发 Observe=1 的 GET,
    并等探头确认(收到不含 Observe 的响应才算释放);确认前旧订阅一直占着
    名额,新订阅请求排队等待,反复点开始也不能跳过确认。
  * 探头收不到注销报文时,网关按 DEREG_RETRY_INTERVAL 周期重发注销,直到
    确认为止;探头恢复后无需重启网关,排队的监看自动开始。
  * 等待中的窗口关闭后,网关仍会把旧订阅注销到底,但不会替它开新订阅。
  * 重新订阅后只用新订阅的通知更新温度(按订阅代数 gen 防旧通知串扰)。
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
# 注销确认:单次尝试等待探头响应的秒数;未确认则每隔 DEREG_RETRY_INTERVAL 秒重发
DEREG_ATTEMPT_TIMEOUT = float(os.environ.get("DEREG_ATTEMPT_TIMEOUT", "1.5"))
DEREG_RETRY_INTERVAL = float(os.environ.get("DEREG_RETRY_INTERVAL", "2.0"))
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


class _PendingStart:
    """一个排队等待名额的监看请求(旧订阅注销确认前不予建立)。"""

    def __init__(self, watcher: Watcher, probe: str):
        self.watcher = watcher
        self.probe = probe
        self.since = time.monotonic()


class DeregistrationExchange:
    """一次注销尝试的响应匹配器。

    aiocoap 0.4 没有"用指定 token 发请求"的公开 API(TokenManager.request 总会
    重新分配 token),而 RFC 7641 要求注销报文复用原订阅的 token。这里模仿
    TokenManager.request 的做法,把本交换手工登记进 outgoing_requests,使探头
    对注销报文的响应能按 (token, remote) 匹配回来;process_response 只要求
    登记对象提供 .request / add_response / add_exception,与 aiocoap 内部其它
    请求走同一条匹配路径。
    """

    def __init__(self, dereg_message):
        self.request = dereg_message
        self.confirmed = None   # 收到不含 Observe 的响应 → 探头已释放订阅
        self.stale = 0          # 旧订阅的迟到通知(带 Observe 的响应)计数
        self.failure = None     # 交换级错误(如对端 RST、传输关闭)
        self.done = asyncio.get_running_loop().create_future()
        self.reregister = None  # 迟到通知弹出登记后重新挂回的回调

    def add_response(self, response, is_last=False):
        # TokenManager.process_response 调用前已按 final 弹出登记;带 Observe
        # 的是旧订阅的迟到通知而非注销确认,需重新挂回继续等真正的确认。
        if response.opt.observe is not None:
            self.stale += 1
            if self.reregister is not None:
                self.reregister()
            return
        self.confirmed = response
        if not self.done.done():
            self.done.set_result(True)

    def add_exception(self, exception):
        self.failure = exception
        if not self.done.done():
            self.done.set_result(False)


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

    async def stop_local(self):
        """停止本地消费(取消观察、结束接收任务);线上注销由管理器负责。"""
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

    async def send_deregistration_best_effort(self, coap):
        """关机路径:尽力发一次注销(CON,由 aiocoap 重传),不等确认。"""
        msg = self.request_message
        if msg is None or msg.token is None:
            return
        try:
            dereg = aiocoap.Message(code=aiocoap.GET, uri=self.uri, observe=1)
            dereg.token = msg.token  # 同一 token,探头端据此释放订阅
            ri = await coap.find_remote_and_interface(dereg)
            ri.token_interface.send_message(
                dereg,
                lambda: log.warning("deregistration send failed (gen %d)", self.gen))
            log.info("best-effort deregistration sent for %s (gen %d)",
                     self.probe, self.gen)
        except Exception:
            log.exception("failed to send deregistration (gen %d)", self.gen)


class SubscriptionManager:
    """管理唯一一条上游订阅及所有监看窗口。

    名额状态机:
      current   — 在用订阅(有窗口在看,或最后一路停看后的空闲保留期)
      releasing — 正在注销确认的订阅;确认前一直占着名额,新订阅只能排队
      两者皆空  — 名额空闲,可立即建立新订阅
    """

    def __init__(self, probes: dict):
        self.probes = probes
        self.coap = None
        self.clients = set()    # 所有已连接窗口
        self.watchers = set()   # 正在监看的窗口(必然都看同一探头)
        self.pending = []       # 排队等名额的监看请求(FIFO)
        self.current = None     # 当前 Subscription 或 None
        self.releasing = None   # 注销确认中的 Subscription 或 None
        self.releasing_since = None
        self.release_task = None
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
        if self.release_task is not None:
            self.release_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.release_task
        async with self.lock:
            self._cancel_idle_locked()
            subs = [s for s in (self.current, self.releasing) if s is not None]
            self.current = None
            self.releasing = None
            for sub in subs:
                await sub.stop_local()
                await sub.send_deregistration_best_effort(self.coap)
        if self.coap is not None:
            await self.coap.shutdown()

    # ---------- 状态快照 ----------
    def snapshot(self) -> dict:
        return {
            "subscription": None if self.current is None else {
                "probe": self.current.probe,
                "gen": self.current.gen,
            },
            "releasing": None if self.releasing is None else {
                "probe": self.releasing.probe,
                "gen": self.releasing.gen,
                "waiting_for": round(time.monotonic() - self.releasing_since, 1),
            },
            "pending": len(self.pending),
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

    async def _begin_release_locked(self):
        """把当前订阅转入"注销确认中":名额在探头确认前一直由它占着。"""
        self._cancel_idle_locked()
        sub = self.current
        self.current = None
        self.last_payload = None
        self.releasing = sub
        self.releasing_since = time.monotonic()
        await sub.stop_local()
        self.release_task = asyncio.create_task(
            self._release_loop(sub), name=f"release-{sub.probe}-gen{sub.gen}")
        log.info("deregistering subscription to %s (gen %d); "
                 "slot stays occupied until the probe confirms",
                 sub.probe, sub.gen)

    async def _release_loop(self, sub: Subscription):
        """反复注销直到探头确认释放;确认前名额不释放、新订阅不建立。"""
        attempt = 0
        while True:
            attempt += 1
            try:
                await self._send_deregistration_once(sub)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if attempt == 1 or attempt % 30 == 0:
                    log.warning("deregistration gen %d attempt %d not confirmed "
                                "(%r); retrying every %.1fs",
                                sub.gen, attempt, exc, DEREG_RETRY_INTERVAL)
                await asyncio.sleep(DEREG_RETRY_INTERVAL)
            else:
                log.info("deregistration confirmed by %s (gen %d, attempt %d)",
                         sub.probe, sub.gen, attempt)
                break
        async with self.lock:
            if self.releasing is sub:
                self.releasing = None
                self.releasing_since = None
            await self._drain_pending_locked()

    async def _send_deregistration_once(self, sub: Subscription):
        """发一次注销报文并等待探头确认;未获确认则抛异常。

        注销按 RFC 7641 用原 token 发 Observe=1 的 GET;报文走 NON,可靠性由
        应用层重试保证(避免与 CoAP 层重传、单交换积压相互干扰)。探头释放订阅
        后回的响应不含 Observe,即为确认;旧订阅迟到的通知(带 Observe)不算。
        """
        msg = sub.request_message
        if msg is None or msg.token is None:
            return  # 订阅请求从未真正发出,无可注销
        dereg = aiocoap.Message(code=aiocoap.GET, uri=sub.uri, observe=1,
                                transport_tuning=aiocoap.Unreliable)
        dereg.token = msg.token
        ri = await self.coap.find_remote_and_interface(dereg)
        key = (dereg.token, dereg.remote)
        exchange = DeregistrationExchange(dereg)

        def reregister():
            # 关闭过程中 TokenManager 会把 outgoing_requests 置 None
            if ri.outgoing_requests is not None:
                ri.outgoing_requests[key] = exchange

        exchange.reregister = reregister
        reregister()
        try:
            ri.token_interface.send_message(dereg, lambda: None)
            await asyncio.wait_for(asyncio.shield(exchange.done),
                                   DEREG_ATTEMPT_TIMEOUT)
        finally:
            if ri.outgoing_requests is not None:
                ri.outgoing_requests.pop(key, None)
        if exchange.confirmed is None:
            raise TimeoutError(
                f"deregistration not confirmed (failure={exchange.failure!r})")

    async def _drain_pending_locked(self):
        """名额释放后按先来后到处理排队请求;已关闭的窗口直接跳过。"""
        while self.pending:
            entry = self.pending[0]
            if entry.watcher not in self.clients:
                # 等待中的窗口已关闭:不为它开新订阅
                self.pending.pop(0)
                continue
            self.pending.pop(0)
            try:
                await self._create_subscription_locked(entry.probe)
            except Exception as exc:
                log.exception("subscribe to %s failed", entry.probe)
                await self._safe_send(entry.watcher, {
                    "type": "error", "reason": "upstream",
                    "message": f"订阅 {entry.probe} 失败:{exc}"})
                continue
            await self._attach_watcher_locked(entry.watcher, entry.probe)
            # 其余排队者:同探头的共享新订阅,异探头的按占用拒绝
            for other in list(self.pending):
                self.pending.remove(other)
                if other.watcher not in self.clients:
                    continue
                if other.probe == entry.probe:
                    await self._attach_watcher_locked(other.watcher, other.probe)
                else:
                    await self._safe_send(other.watcher, {
                        "type": "error", "reason": "busy",
                        "message": f"网关被占用:{len(self.watchers)} 个窗口正在监看 "
                                   f"{entry.probe},请等其停止后再试"})
            break
        await self._broadcast_status()

    async def _attach_watcher_locked(self, watcher: Watcher, probe: str):
        self._cancel_idle_locked()
        self.watchers.add(watcher)
        await self._safe_send(watcher, {"type": "started", "probe": probe,
                                        "gen": self.current.gen})
        if self.last_payload is not None:
            await self._safe_send(watcher, self.last_payload)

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
            log.info("idle timeout reached, deregistering subscription")
            await self._begin_release_locked()
            await self._broadcast_status()

    # ---------- 排队请求(均需持锁调用) ----------
    def _pending_entry(self, watcher: Watcher):
        for entry in self.pending:
            if entry.watcher is watcher:
                return entry
        return None

    def _set_pending_locked(self, watcher: Watcher, probe: str):
        entry = self._pending_entry(watcher)
        if entry is None:
            self.pending.append(_PendingStart(watcher, probe))
        else:
            entry.probe = probe  # 反复点开始:可改目标探头,但仍须等确认

    def _drop_pending(self, watcher: Watcher) -> bool:
        entry = self._pending_entry(watcher)
        if entry is not None:
            self.pending.remove(entry)
            return True
        return False

    async def _send_waiting_locked(self, watcher: Watcher, probe: str):
        holding = self.releasing.probe
        await self._safe_send(watcher, {
            "type": "waiting", "probe": probe, "holding": holding,
            "message": f"{holding} 的订阅正在注销确认中,名额释放后自动开始监看 {probe}"})

    # ---------- 窗口动作 ----------
    async def connect(self, watcher: Watcher):
        async with self.lock:
            self.clients.add(watcher)
            await watcher.send({"type": "status", "gateway": self.snapshot()})

    async def disconnect(self, watcher: Watcher):
        async with self.lock:
            self.clients.discard(watcher)
            was_pending = self._drop_pending(watcher)
            if watcher in self.watchers:
                self.watchers.discard(watcher)
                log.info("watcher %d disconnected (%d left)", watcher.id, len(self.watchers))
                if not self.watchers and self.current is not None:
                    self._schedule_idle_locked()
                await self._broadcast_status()
            elif was_pending:
                # 等待中的窗口关闭:旧订阅继续注销到底,但不替它开新订阅
                log.info("pending watcher %d disconnected; release continues, "
                         "no new subscription for it", watcher.id)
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
            if self.current is not None and self.current.probe == probe:
                # 同探头:共享唯一订阅(空闲保留中的也算)
                self._drop_pending(watcher)
                await self._attach_watcher_locked(watcher, probe)
                await self._broadcast_status()
                return
            if self.current is not None and self.watchers:
                # 还有窗口在看 → 拒绝并提示占用
                await watcher.send({
                    "type": "error", "reason": "busy",
                    "message": f"网关被占用:{len(self.watchers)} 个窗口正在监看 "
                               f"{self.current.probe},请等其停止后再试"})
                return
            if self.current is not None:
                # 空闲保留中的订阅属于另一探头 → 发起注销,确认后才放名额
                log.info("releasing idle subscription to %s for new request %s",
                         self.current.probe, probe)
                await self._begin_release_locked()
            if self.releasing is not None:
                # 名额仍被旧订阅占着 → 排队等确认,反复点开始也不能跳过
                self._set_pending_locked(watcher, probe)
                await self._send_waiting_locked(watcher, probe)
                await self._broadcast_status()
                return
            try:
                await self._create_subscription_locked(probe)
            except Exception as exc:
                log.exception("subscribe to %s failed", probe)
                await watcher.send({"type": "error", "reason": "upstream",
                                    "message": f"订阅 {probe} 失败:{exc}"})
                return
            await self._attach_watcher_locked(watcher, probe)
            await self._broadcast_status()

    async def stop(self, watcher: Watcher):
        async with self.lock:
            if watcher in self.watchers:
                self.watchers.discard(watcher)
                await watcher.send({"type": "stopped"})
                log.info("watcher %d stopped (%d left)", watcher.id, len(self.watchers))
                if not self.watchers and self.current is not None:
                    self._schedule_idle_locked()
                await self._broadcast_status()
                return
            if self._drop_pending(watcher):
                # 取消排队等待
                await watcher.send({"type": "stopped"})
                log.info("watcher %d cancelled its pending request", watcher.id)
                await self._broadcast_status()
                return
            await watcher.send({"type": "error", "reason": "not_watching",
                                "message": "本窗口当前未在监看"})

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
            await self._begin_release_locked()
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
    dereg_mute: float | None = None


@app.post("/api/control")
async def api_control(body: ControlBody):
    """网页改样例温度 / 预置通知延迟 / 预置注销屏蔽,网关经 CoAP 转发给探头。"""
    if body.probe not in PROBES:
        raise HTTPException(status_code=404, detail=f"unknown probe {body.probe}")
    payload = {}
    if body.temperature is not None:
        payload["temperature"] = body.temperature
    if body.delay_next is not None:
        payload["delay_next"] = body.delay_next
    if body.dereg_mute is not None:
        payload["dereg_mute"] = body.dereg_mute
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
