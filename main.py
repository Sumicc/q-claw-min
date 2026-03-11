import asyncio
import json
import time
from typing import Callable
import aiohttp
import websockets

# 配置
APP_ID = ""
APP_SECRET = ""  # https://q.qq.com/qqbot/openclaw/index.html 登录创建私人QQBOT获取
API_BASE = "https://api.sgroup.qq.com"

# 状态
_state = {
    "token": None,
    "token_expire": 0,
    "ws": None,
    "seq": None,
    "handler": None,
    "master_id": None,
    "session": None,
}


async def get_token() -> str:
    """获取 QQ 机器人 access_token，带缓存机制"""
    if _state["token"] and time.time() < _state["token_expire"] - 60:
        return _state["token"]

    async with aiohttp.ClientSession() as session:
        async with session.post(
            "https://bots.qq.com/app/getAppAccessToken",
            json={"appId": APP_ID, "clientSecret": APP_SECRET}
        ) as resp:
            data = await resp.json()
            _state["token"] = data["access_token"]
            _state["token_expire"] = time.time() + int(data.get("expires_in", 7200))
            return _state["token"]


def api_headers() -> dict:
    """生成带认证令牌的 HTTP 请求头"""
    return {"Authorization": f"QQBot {_state['token']}"}


async def send_c2c(user_id: str, content: str, msg_id: str = None):
    """发送 C2C 私聊消息，支持引用回复"""
    if _state["session"] is None:
        _state["session"] = aiohttp.ClientSession()

    payload = {"content": content, "msg_type": 0}
    if msg_id:
        payload["msg_id"] = msg_id

    await _state["session"].post(
        f"{API_BASE}/v2/users/{user_id}/messages",
        headers=api_headers(),
        json=payload
    )


async def heartbeat(interval: float):
    """WebSocket 心跳保活，维持长连接"""
    while _state["ws"]:
        await asyncio.sleep(interval)
        if _state["ws"]:
            await _state["ws"].send(json.dumps({"op": 1, "d": _state["seq"]}))


async def handle_event(data: dict):
    """处理 WebSocket 事件，过滤非主人消息"""
    msg_type = data.get("t")
    payload = data.get("d", {})

    if msg_type == "READY":
        print(f"就绪: {payload.get('session_id', '')[:8]}...")
        return

    if msg_type != "C2C_MESSAGE_CREATE":
        return

    author = payload.get("author", {})
    content = payload.get("content", "")
    user_id = author.get("id")

    # 记录主人
    if _state["master_id"] is None:
        _state["master_id"] = user_id
        print(f"主人: {user_id}")

    # 只响应主人
    if user_id != _state["master_id"]:
        return

    print(f"收到: {content}")

    if _state["handler"]:
        await _state["handler"](payload)


async def connect():
    """建立 WebSocket 连接并处理消息"""
    await get_token()

    async with aiohttp.ClientSession() as session:
        async with session.get(f"{API_BASE}/gateway", headers=api_headers()) as resp:
            ws_url = (await resp.json())["url"]

    async with websockets.connect(ws_url) as ws:
        _state["ws"] = ws

        await ws.send(json.dumps({
            "op": 2,
            "d": {
                "token": f"QQBot {_state['token']}",
                "intents": (1 << 25) | (1 << 26),
                "shard": [0, 1],
                "properties": {"$os": "windows", "$browser": "python", "$device": "python"}
            }
        }))
        print("已连接")

        async for msg in ws:
            data = json.loads(msg)
            op = data.get("op")

            if op == 10:
                asyncio.create_task(heartbeat(data["d"]["heartbeat_interval"] / 1000))
            elif op == 0:
                _state["seq"] = data.get("s")
                await handle_event(data)


async def start():
    """启动机器人，带自动重连机制"""
    while True:
        try:
            await connect()
        except Exception as e:
            print(f"断开: {e}")
            _state["ws"] = None
            await asyncio.sleep(5)


def on_message(handler: Callable):
    """注册消息处理器装饰器"""
    _state["handler"] = handler
    return handler


async def push_task():
    """主动推送任务，每分钟报时一次"""
    while _state["master_id"] is None:
        await asyncio.sleep(1)

    master_id = _state["master_id"]
    await send_c2c(master_id, "已上线，开始1分钟报时")

    while True:
        await asyncio.sleep(60)
        await send_c2c(master_id, f"⏰ {time.strftime('%H:%M')}")


@on_message
async def handle(msg: dict):
    """处理主人消息，关键词回复"""
    content = msg.get("content", "")
    msg_id = msg.get("id")

    replies = {
        "你好": "你好！🤖",
        "帮助": "命令: 你好、时间",
    }
    reply = replies.get(content)

    if "时间" in content:
        reply = f"时间: {time.strftime('%H:%M:%S')}"

    if reply:
        await send_c2c(_state["master_id"], reply, msg_id)


async def main():
    """程序入口"""
    print("启动...")
    await asyncio.gather(start(), push_task())


if __name__ == "__main__":
    asyncio.run(main())
