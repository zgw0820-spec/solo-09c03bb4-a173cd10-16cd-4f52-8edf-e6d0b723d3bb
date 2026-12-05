"""样例温度探头:CoAP 服务器,通过 UDP 提供可 Observe 的温度资源。

资源:
  GET /temperature  可 Observe 的温度(JSON)
  POST /control     {"temperature": T, "delay_next": S} 改温度 / 预置一次性通知延迟
  GET /stats        探头侧订阅统计(在用订阅数、累计建立次数)
"""
import asyncio
import json
import logging
import os
import time

import aiocoap
import aiocoap.resource as resource

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(name)s %(levelname)s %(message)s")
log = logging.getLogger("probe")

CONTENT_FORMAT_JSON = 50


class ProbeState:
    def __init__(self, name: str, temperature: float):
        self.name = name
        self.temperature = temperature
        self.delay_next = 0.0              # 一次性延迟(秒),作用于下一条通知
        self.active_subscriptions = 0      # 在用订阅数
        self.cumulative_subscriptions = 0  # 累计建立次数
        self._last_obs_count = 0


class TemperatureResource(resource.ObservableResource):
    """GET /temperature — 可 Observe 的温度资源。"""

    def __init__(self, state: ProbeState):
        super().__init__()
        self.state = state

    async def render_get(self, request):
        payload = json.dumps({
            "probe": self.state.name,
            "temperature": self.state.temperature,
            "ts": time.time(),
        }).encode()
        msg = aiocoap.Message(payload=payload)
        msg.opt.content_format = CONTENT_FORMAT_JSON
        return msg

    def update_observation_count(self, count):
        # aiocoap 在观察者数量变化时回调;增量即新建立的订阅数
        if count > self.state._last_obs_count:
            self.state.cumulative_subscriptions += count - self.state._last_obs_count
        self.state._last_obs_count = count
        self.state.active_subscriptions = count
        log.info("observations: active=%d cumulative=%d",
                 count, self.state.cumulative_subscriptions)


class ControlResource(resource.Resource):
    """POST /control — 修改样例温度,可预置下一条通知的一次性延迟。"""

    def __init__(self, state: ProbeState, temperature_resource: TemperatureResource):
        super().__init__()
        self.state = state
        self.temperature_resource = temperature_resource

    async def render_post(self, request):
        try:
            data = json.loads(request.payload.decode() or "{}")
        except (ValueError, UnicodeDecodeError):
            return aiocoap.Message(code=aiocoap.BAD_REQUEST, payload=b"invalid json")

        if data.get("delay_next") is not None:
            # 预置一次性延迟:下一条通知推迟 delay_next 秒发出
            self.state.delay_next = max(0.0, float(data["delay_next"]))

        if data.get("temperature") is not None:
            self.state.temperature = float(data["temperature"])
            delay = self.state.delay_next
            self.state.delay_next = 0.0
            if delay > 0:
                log.info("temperature -> %.2f, notification delayed %.1fs",
                         self.state.temperature, delay)
                asyncio.get_running_loop().call_later(delay, self._notify)
            else:
                log.info("temperature -> %.2f, notifying now", self.state.temperature)
                self._notify()

        payload = json.dumps({
            "temperature": self.state.temperature,
            "delay_next": self.state.delay_next,
        }).encode()
        msg = aiocoap.Message(code=aiocoap.CHANGED, payload=payload)
        msg.opt.content_format = CONTENT_FORMAT_JSON
        return msg

    def _notify(self):
        self.temperature_resource.updated_state()


class StatsResource(resource.Resource):
    """GET /stats — 探头侧订阅统计。"""

    def __init__(self, state: ProbeState):
        super().__init__()
        self.state = state

    async def render_get(self, request):
        payload = json.dumps({
            "probe": self.state.name,
            "temperature": self.state.temperature,
            "active_subscriptions": self.state.active_subscriptions,
            "cumulative_subscriptions": self.state.cumulative_subscriptions,
            "delay_next": self.state.delay_next,
        }).encode()
        msg = aiocoap.Message(payload=payload)
        msg.opt.content_format = CONTENT_FORMAT_JSON
        return msg


async def main():
    name = os.environ.get("PROBE_NAME", "probe")
    initial_temp = float(os.environ.get("INITIAL_TEMP", "20.0"))
    port = int(os.environ.get("COAP_PORT", "5683"))

    state = ProbeState(name, initial_temp)
    temperature = TemperatureResource(state)
    root = resource.Site()
    root.add_resource(["temperature"], temperature)
    root.add_resource(["control"], ControlResource(state, temperature))
    root.add_resource(["stats"], StatsResource(state))

    # 仅 UDP(窄带),不启 TCP/TLS/WS 传输
    await aiocoap.Context.create_server_context(root, bind=("0.0.0.0", port),
                                                transports=["udp6"])
    log.info("probe %s: coap udp/%d resources: /temperature /control /stats",
             name, port)
    await asyncio.Event().wait()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
