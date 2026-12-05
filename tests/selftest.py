#!/usr/bin/env python3
"""端到端自测:驱动网关 HTTP/WebSocket 接口,验证需求行为。

前置:网关已在 BASE 运行,且两个探头可达(本地或 docker compose)。

覆盖:
  1. 开始监看 → 建立上游订阅,温度通知到达
  2. 第二个窗口监看同一探头 → 共享订阅(探头侧在用数不变)
  3. 有窗口在看时,另一探头请求 → 拒绝并提示占用
  4. 停掉一路,其余窗口照常收温度
  5. 最后一路停看后订阅最多保留 3 秒,随后探头侧订阅释放
  6. 空闲保留期间请求另一探头 → 先退空闲订阅再接新订阅
  7. 延迟一条通知(一次性)
  8. 重新订阅后只用新订阅的通知(代数隔离),累计建立次数递增
  9. 注销被延迟时:名额仍被原探头占着,换看排队等待,反复点开始也不能
     跳过确认;全程两探头订阅总数 ≤ 1;探头恢复后自动开始,无需重启网关
 10. 等待中的窗口关闭:旧订阅仍被注销到底,且不替它开新订阅
 11. 恢复后立即可监看;同探头窗口仍共享一条订阅
"""
import asyncio
import contextlib
import json
import sys
import time

import httpx
import websockets

BASE = "http://127.0.0.1:8000"
WS_URL = "ws://127.0.0.1:8000/ws"
IDLE_TIMEOUT = 3.0

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond)))
    mark = "PASS" if cond else "FAIL"
    suffix = f"  [{detail}]" if detail and not cond else ""
    print(f"[{mark}] {name}{suffix}", flush=True)


async def until(pred, timeout, interval=0.05):
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        if pred():
            return True
        await asyncio.sleep(interval)
    return bool(pred())


class Window:
    """模拟一个监看窗口(一条 WebSocket 连接)。"""

    def __init__(self, name):
        self.name = name
        self.ws = None
        self.task = None
        self.temps = []     # temperature 消息
        self.errors = []    # error 消息
        self.started = []   # started 消息
        self.waiting = []   # waiting 消息(排队等名额)
        self.stopped = 0

    async def connect(self):
        self.ws = await websockets.connect(WS_URL)
        self.task = asyncio.create_task(self._pump())

    async def _pump(self):
        try:
            async for raw in self.ws:
                msg = json.loads(raw)
                t = msg.get("type")
                if t == "temperature":
                    self.temps.append(msg)
                elif t == "error":
                    self.errors.append(msg)
                elif t == "started":
                    self.started.append(msg)
                elif t == "waiting":
                    self.waiting.append(msg)
                elif t == "stopped":
                    self.stopped += 1
        except websockets.ConnectionClosed:
            pass

    async def start(self, probe):
        await self.ws.send(json.dumps({"action": "start", "probe": probe}))

    async def stop(self):
        await self.ws.send(json.dumps({"action": "stop"}))

    async def close(self):
        if self.ws:
            await self.ws.close()
        if self.task:
            self.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.task

    def has_temp(self, value):
        return any(abs(t["temperature"] - value) < 1e-9 for t in self.temps)


async def stats(client):
    r = await client.get(f"{BASE}/api/stats", timeout=5)
    r.raise_for_status()
    return r.json()


async def set_temp(client, probe, temp, delay=None):
    body = {"probe": probe, "temperature": temp}
    if delay is not None:
        body["delay_next"] = delay
    r = await client.post(f"{BASE}/api/control", json=body, timeout=5)
    return r.status_code == 200


async def arm_dereg_mute(client, probe, seconds):
    """预置注销屏蔽:接下来 seconds 秒内,探头丢弃所有注销报文。"""
    r = await client.post(f"{BASE}/api/control",
                          json={"probe": probe, "dereg_mute": seconds}, timeout=5)
    return r.status_code == 200


async def main():
    async with httpx.AsyncClient() as client:
        # 0. 等待网关就绪
        ready = False
        for _ in range(60):
            try:
                s = await stats(client)
                if not s["gateway"]["subscription"] and not s["gateway"]["releasing"]:
                    ready = True
                    break
            except Exception:
                pass
            await asyncio.sleep(0.5)
        check("网关就绪且初始无订阅", ready)
        if not ready:
            return

        # 1. 窗口1 监看 probe1 → 建立订阅并收到温度
        w1 = Window("w1")
        await w1.connect()
        await w1.start("probe1")
        got_started = await until(lambda: len(w1.started) == 1, 3)
        got_temp = await until(lambda: len(w1.temps) >= 1, 3)
        s = await stats(client)
        check("窗口1开始监看 probe1:started+首条温度", got_started and got_temp)
        check("探头1在用订阅=1,累计=1",
              s["probes"]["probe1"]["active_subscriptions"] == 1
              and s["probes"]["probe1"]["cumulative_subscriptions"] == 1,
              json.dumps(s["probes"]["probe1"]))
        gen1 = w1.started[0]["gen"] if w1.started else None

        # 2. 窗口2 监看同一探头 → 共享订阅
        w2 = Window("w2")
        await w2.connect()
        await w2.start("probe1")
        await until(lambda: len(w2.started) == 1, 3)
        s = await stats(client)
        check("窗口2共享订阅:探头1在用仍为1,累计仍为1",
              s["probes"]["probe1"]["active_subscriptions"] == 1
              and s["probes"]["probe1"]["cumulative_subscriptions"] == 1,
              json.dumps(s["probes"]["probe1"]))
        check("网关监看窗口数=2", s["gateway"]["watchers"] == 2,
              json.dumps(s["gateway"]))
        check("窗口2立即看到当前温度",
              await until(lambda: len(w2.temps) >= 1, 3))

        # 3. 窗口3 请求另一探头 → 占用拒绝
        w3 = Window("w3")
        await w3.connect()
        await w3.start("probe2")
        got_busy = await until(
            lambda: any(e.get("reason") == "busy" for e in w3.errors), 3)
        check("有窗口在看时,另一探头请求被拒绝(占用)",
              got_busy and not w3.started,
              json.dumps(w3.errors))
        await w3.close()

        # 4. 改温度,两窗口都收到;停掉 w1 后 w2 照常收
        await set_temp(client, "probe1", 31.1)
        both = await until(lambda: w1.has_temp(31.1) and w2.has_temp(31.1), 3)
        check("两窗口同时收到 31.1", both)
        n1 = len(w1.temps)
        await w1.stop()
        await until(lambda: w1.stopped == 1, 3)
        await set_temp(client, "probe1", 31.2)
        check("停掉 w1 后 w2 照常收到 31.2",
              await until(lambda: w2.has_temp(31.2), 3))
        await asyncio.sleep(1.0)
        check("w1 停止后不再收到通知", len(w1.temps) == n1,
              f"n1={n1} now={len(w1.temps)}")
        await w1.close()

        # 5. 最后一路停看 → 订阅最多保留 3 秒后注销
        await w2.stop()
        await until(lambda: w2.stopped == 1, 3)
        await asyncio.sleep(1.0)
        s = await stats(client)
        check("最后一路停看 1 秒后订阅仍保留(空闲窗口内)",
              s["gateway"]["subscription"] is not None
              and s["probes"]["probe1"]["active_subscriptions"] == 1,
              json.dumps(s))
        await asyncio.sleep(IDLE_TIMEOUT + 1.0)
        s = await stats(client)
        check("空闲超时后订阅注销:网关无订阅,探头1在用=0",
              s["gateway"]["subscription"] is None
              and s["probes"]["probe1"]["active_subscriptions"] == 0,
              json.dumps(s))
        await w2.close()

        # 6. 空闲保留期间请求另一探头 → 先退空闲订阅再接
        w4 = Window("w4")
        await w4.connect()
        await w4.start("probe1")
        await until(lambda: len(w4.started) == 1, 3)
        gen2 = w4.started[0]["gen"]
        s = await stats(client)
        check("重新订阅 probe1:累计=2,代数递增",
              s["probes"]["probe1"]["cumulative_subscriptions"] == 2
              and gen2 == gen1 + 1,
              f"gen1={gen1} gen2={gen2} stats={json.dumps(s['probes']['probe1'])}")
        await w4.stop()
        await until(lambda: w4.stopped == 1, 3)
        await asyncio.sleep(0.5)  # 处于 3 秒空闲保留期内
        w5 = Window("w5")
        await w5.connect()
        await w5.start("probe2")
        ok5 = await until(lambda: len(w5.started) == 1, 3)
        busy5 = any(e.get("reason") == "busy" for e in w5.errors)
        check("空闲保留期内可改看另一探头(不被占用拒绝)", ok5 and not busy5,
              json.dumps(w5.errors))
        s = await stats(client)
        check("空闲订阅已退掉:探头1在用=0;探头2在用=1,累计=1",
              s["probes"]["probe1"]["active_subscriptions"] == 0
              and s["probes"]["probe2"]["active_subscriptions"] == 1
              and s["probes"]["probe2"]["cumulative_subscriptions"] == 1,
              json.dumps(s["probes"]))
        await w4.close()

        # 7. 延迟一条通知
        await set_temp(client, "probe2", 40.1, delay=2.0)
        await asyncio.sleep(1.2)
        not_yet = not w5.has_temp(40.1)
        got_late = await until(lambda: w5.has_temp(40.1), 3.0)
        check("延迟通知:1.2s 时未到达,之后到达", not_yet and got_late,
              f"not_yet={not_yet} got_late={got_late}")

        # 8. 重新订阅后只用新订阅的通知
        await w5.stop()
        await until(lambda: w5.stopped == 1, 3)
        await asyncio.sleep(IDLE_TIMEOUT + 1.0)  # 等空闲注销
        w6 = Window("w6")
        await w6.connect()
        await w6.start("probe2")
        await until(lambda: len(w6.started) == 1, 3)
        gen_new = w6.started[0]["gen"]
        s = await stats(client)
        check("再次订阅 probe2:累计=2",
              s["probes"]["probe2"]["cumulative_subscriptions"] == 2,
              json.dumps(s["probes"]["probe2"]))
        await set_temp(client, "probe2", 41.2)
        check("新订阅收到 41.2", await until(lambda: w6.has_temp(41.2), 3))
        check("w6 所有通知都来自新订阅(代数隔离)",
              all(t["gen"] == gen_new for t in w6.temps),
              json.dumps([(t["gen"], t["temperature"]) for t in w6.temps]))
        await w6.close()
        await w5.close()

        # 收尾:等最后一个订阅注销,确认探头侧归零
        await asyncio.sleep(IDLE_TIMEOUT + 1.5)
        s = await stats(client)
        check("全部结束后探头侧在用订阅均为 0",
              s["probes"]["probe1"]["active_subscriptions"] == 0
              and s["probes"]["probe2"]["active_subscriptions"] == 0,
              json.dumps(s["probes"]))

        # 9. 注销被延迟时的换看流程(核心修复)
        w7 = Window("w7")
        await w7.connect()
        await w7.start("probe1")
        await until(lambda: len(w7.started) == 1, 3)
        await until(lambda: len(w7.temps) >= 1, 3)

        # 预置 probe1 注销屏蔽 6 秒:模拟窄带上行丢包,探头迟迟收不到注销
        await arm_dereg_mute(client, "probe1", 6.0)

        # 全程采样:两探头订阅总数任何时候都不应超过 1
        totals = []
        sampling = True

        async def sample_totals():
            while sampling:
                try:
                    st = await stats(client)
                    totals.append(sum(st["probes"][p].get("active_subscriptions", 0)
                                      for p in ("probe1", "probe2")))
                except Exception:
                    pass
                await asyncio.sleep(0.4)

        sampler = asyncio.create_task(sample_totals())

        await w7.stop()
        await until(lambda: w7.stopped == 1, 3)
        await asyncio.sleep(IDLE_TIMEOUT + 0.5)  # 空闲计时结束 → 发起注销但被丢弃
        s = await stats(client)
        check("注销被延迟:网关显示释放中,名额仍被 probe1 占着",
              s["gateway"]["subscription"] is None
              and s["gateway"]["releasing"] is not None
              and s["gateway"]["releasing"]["probe"] == "probe1",
              json.dumps(s["gateway"]))
        check("确认前探头1在用订阅仍为 1",
              s["probes"]["probe1"]["active_subscriptions"] == 1,
              json.dumps(s["probes"]["probe1"]))

        # 改看 probe2:反复点开始也不能跳过确认
        w8 = Window("w8")
        await w8.connect()
        for _ in range(3):
            await w8.start("probe2")
            await asyncio.sleep(0.2)
        await asyncio.sleep(0.8)
        check("反复点开始仍等待:未 started,waiting 显示 probe1 占名额",
              not w8.started
              and any(m.get("holding") == "probe1" for m in w8.waiting),
              json.dumps({"started": w8.started, "waiting": w8.waiting}))
        s = await stats(client)
        check("确认前不建立新订阅:探头2在用=0,探头1在用=1",
              s["probes"]["probe2"]["active_subscriptions"] == 0
              and s["probes"]["probe1"]["active_subscriptions"] == 1,
              json.dumps(s["probes"]))
        check("网关状态显示 1 个窗口在等待,名额被 probe1 占着",
              s["gateway"]["pending"] == 1
              and s["gateway"]["releasing"] is not None
              and s["gateway"]["releasing"]["probe"] == "probe1",
              json.dumps(s["gateway"]))

        # 屏蔽期满 → 注销确认 → 排队请求自动开始(无需重启网关)
        got_started = await until(lambda: len(w8.started) == 1, 10)
        check("探头恢复收注销后,等待中的监看自动开始", got_started)
        s = await stats(client)
        check("确认后:探头1在用=0,探头2在用=1",
              s["probes"]["probe1"]["active_subscriptions"] == 0
              and s["probes"]["probe2"]["active_subscriptions"] == 1,
              json.dumps(s["probes"]))
        check("w8 收到 probe2 温度", await until(lambda: len(w8.temps) >= 1, 3))
        sampling = False
        await sampler
        check("全程两探头订阅总数 ≤ 1(单订阅约束)",
              bool(totals) and max(totals) <= 1,
              f"max={max(totals) if totals else 'n/a'}")

        # 10. 等待中的窗口关闭:旧订阅仍清理到底,不替它开新订阅
        await arm_dereg_mute(client, "probe2", 6.0)
        await w8.stop()
        await until(lambda: w8.stopped == 1, 3)
        w9 = Window("w9")
        await w9.connect()
        await w9.start("probe1")  # 空闲保留期内换看 → 排队等注销确认
        got_waiting = await until(lambda: len(w9.waiting) >= 1, 3)
        check("换看请求进入等待(注销被屏蔽)", got_waiting,
              json.dumps(w9.errors))
        await w9.close()          # 等待中的窗口关掉
        await asyncio.sleep(8.0)  # 屏蔽 6s + 重试间隔,足够完成确认
        s = await stats(client)
        check("等待窗口关闭后:旧订阅仍被注销(探头2在用=0)",
              s["probes"]["probe2"]["active_subscriptions"] == 0,
              json.dumps(s["probes"]))
        check("不替已关闭窗口开新订阅:探头1在用=0,网关无订阅无等待",
              s["probes"]["probe1"]["active_subscriptions"] == 0
              and s["gateway"]["subscription"] is None
              and s["gateway"]["releasing"] is None
              and s["gateway"]["pending"] == 0,
              json.dumps(s))
        await w8.close()

        # 11. 恢复后无需重启即可监看;同探头窗口仍共享一条订阅
        w10 = Window("w10")
        await w10.connect()
        await w10.start("probe1")
        ok10 = await until(lambda: len(w10.started) == 1, 3)
        w11 = Window("w11")
        await w11.connect()
        await w11.start("probe1")
        ok11 = await until(lambda: len(w11.started) == 1, 3)
        s = await stats(client)
        check("恢复后可立即监看:两窗口共享,探头1在用=1",
              ok10 and ok11
              and s["probes"]["probe1"]["active_subscriptions"] == 1,
              json.dumps(s["probes"]["probe1"]))
        await set_temp(client, "probe1", 33.3)
        check("两窗口都收到 33.3",
              await until(lambda: w10.has_temp(33.3) and w11.has_temp(33.3), 3))
        await w10.close()
        await w11.close()
        await asyncio.sleep(IDLE_TIMEOUT + 2.0)
        s = await stats(client)
        check("收尾:两探头在用订阅均为 0,网关无订阅",
              s["probes"]["probe1"]["active_subscriptions"] == 0
              and s["probes"]["probe2"]["active_subscriptions"] == 0
              and s["gateway"]["subscription"] is None
              and s["gateway"]["releasing"] is None,
              json.dumps(s))


if __name__ == "__main__":
    asyncio.run(main())
    failed = [n for n, ok in RESULTS if not ok]
    print(f"\n==== {len(RESULTS) - len(failed)}/{len(RESULTS)} 项通过 ====")
    if failed:
        print("未通过:")
        for n in failed:
            print(" -", n)
    sys.exit(1 if failed else 0)
