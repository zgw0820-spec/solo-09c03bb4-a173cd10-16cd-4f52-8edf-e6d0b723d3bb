"""样例温度探头:CoAP 服务器,通过 UDP 提供可 Observe 的温度资源。

资源:
  GET /temperature  可 Observe 的温度(JSON)
  POST /control     {"temperature": T, "delay_next": S, "dereg_mute": S}
                    改温度 / 预置一次性通知延迟 / 预置注销屏蔽(模拟窄带上行丢包)
  GET /stats        探头侧订阅统计(在用订阅数、累计建立次数、注销屏蔽状态)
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
        self.dereg_mute_until = 0.0        # 注销屏蔽截止时刻(monotonic)
        self.dropped_deregistrations = 0   # 屏蔽期内丢弃的注销报文数
        self._last_obs_count = 0

    def dereg_mute_remaining(self) -> float:
        return max(0.0, self.dereg_mute_until - time.monotonic())


def install_dereg_mute(context, state: ProbeState):
    """在报文分发入口包一层:屏蔽期内静默丢弃注销(Observe=1)请求。

    用于演示窄带上行丢包:探头"迟迟收不到"注销报文,既不释放订阅也不回应。
    丢弃发生在 aiocoap 处理之前,效果等同于报文根本没到达探头。
    """
    for token_manager in context.request_interfaces:
        message_manager = token_manager.token_interface
        original_dispatch = message_manager.dispatch_message

        def dispatch(message, _original=original_dispatch, _state=state):
            if (message.code.is_request() and message.opt.observe == 1
                    and _state.dereg_mute_remaining() > 0):
                _state.dropped_deregistrations += 1
                log.warning("dereg_mute: deregistration dropped as if lost "
                            "(total %d, mute %.1fs left)",
                            _state.dropped_deregistrations,
                            _state.dereg_mute_remaining())
                return
            return _original(message)

        message_manager.dispatch_message = dispatch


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

        if data.get("dereg_mute") is not None:
            # 预置注销屏蔽:接下来 dereg_mute 秒内丢弃所有注销报文
            seconds = max(0.0, float(data["dereg_mute"]))
            self.state.dereg_mute_until = time.monotonic() + seconds
            log.info("dereg_mute armed: deregistrations dropped for %.1fs", seconds)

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
            "dereg_mute_remaining": round(self.state.dereg_mute_remaining(), 1),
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
            "dereg_mute_remaining": round(self.state.dereg_mute_remaining(), 1),
            "dropped_deregistrations": self.state.dropped_deregistrations,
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
    context = await aiocoap.Context.create_server_context(
        root, bind=("0.0.0.0", port), transports=["udp6"])
    install_dereg_mute(context, state)
    log.info("probe %s: coap udp/%d resources: /temperature /control /stats",
             name, port)
    await asyncio.Event().wait()  # run forever


if __name__ == "__main__":
    asyncio.run(main())
