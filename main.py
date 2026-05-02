import asyncio
import json
import time
import re
import socket
import subprocess
import platform
from typing import Callable
import aiohttp
import websockets

# 配置
APP_ID = ""
APP_SECRET = ""  # https://q.qq.com/qqbot/openclaw/index.html 登录创建私人QQBOT获取
API_BASE = "https://api.sgroup.qq.com"

# WOL 配置文件路径
CONFIG_FILE = "wol_config.json"

# 默认配置
DEFAULT_CONFIG = {
    'target_mac': '',
    'target_ip': '',
    'broadcast_ip': '255.255.255.255',
    'wol_port': 9
}

# 状态
_state = {
    "token": None,
    "token_expire": 0,
    "ws": None,
    "seq": None,
    "handler": None,
    "master_id": None,
    "session": None,
    "config": DEFAULT_CONFIG.copy()
}


def load_config():
    """加载 WOL 配置文件"""
    try:
        with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
            config = json.load(f)
            return {**DEFAULT_CONFIG, **config}
    except:
        return DEFAULT_CONFIG.copy()


def save_config(config):
    """保存 WOL 配置到文件"""
    with open(CONFIG_FILE, 'w', encoding='utf-8') as f:
        json.dump(config, f, indent=2, ensure_ascii=False)


def valid_mac(mac):
    """验证 MAC 地址格式"""
    return re.match(r'^([0-9A-Fa-f]{2}[:-]){5}([0-9A-Fa-f]{2})$', mac) is not None


def check_host(ip):
    """Ping 检测主机是否在线"""
    try:
        is_win = platform.system().lower() == 'windows'
        timeout = '500' if is_win else '0.5'
        cmd = ['ping', '-n' if is_win else '-c', '1', '-w' if is_win else '-W', timeout, ip]
        return subprocess.run(cmd, capture_output=True, timeout=3).returncode == 0
    except:
        return False


def send_wol(mac, broadcast_ip, wol_port):
    """发送 Wake-on-LAN 魔术包"""
    try:
        mac = mac.replace(':', '').replace('-', '').replace('.', '')
        if len(mac) != 12:
            return False
        
        data = bytes.fromhex('FF' * 6 + mac * 16)
        
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        sock.sendto(data, (broadcast_ip, wol_port))
        sock.close()
        return True
    except:
        return False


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
            print(f"Token 已刷新，有效期至: {time.strftime('%H:%M:%S', time.localtime(_state['token_expire']))}")
            return _state["token"]


def api_headers() -> dict:
    """生成带认证令牌的 HTTP 请求头"""
    return {"Authorization": f"QQBot {_state['token']}"}


async def send_c2c(user_id: str, content: str, msg_id: str = None):
    """发送 C2C 私聊消息，支持引用回复"""
    # 确保 token 有效
    await get_token()
    
    if _state["session"] is None:
        _state["session"] = aiohttp.ClientSession()

    payload = {"content": content, "msg_type": 0}
    if msg_id:
        payload["msg_id"] = msg_id

    async with _state["session"].post(
        f"{API_BASE}/v2/users/{user_id}/messages",
        headers=api_headers(),
        json=payload
    ) as resp:
        if resp.status == 200:
            print(f"回复成功: {content[:30]}...")
        else:
            print(f"回复失败: {resp.status}, {await resp.text()}")


async def heartbeat(interval: float):
    """WebSocket 心跳保活，维持长连接"""
    while _state["ws"]:
        await asyncio.sleep(interval)
        if _state["ws"]:
            try:
                await _state["ws"].send(json.dumps({"op": 1, "d": _state["seq"]}))
            except:
                break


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
        _state["config"] = load_config()
        print(f"主人: {user_id}")

    # 只响应主人
    if user_id != _state["master_id"]:
        return

    print(f"收到: {content}")

    if _state["handler"]:
        try:
            await _state["handler"](payload)
        except Exception as e:
            print(f"处理消息出错: {e}")
            await send_c2c(_state["master_id"], f"处理出错: {e}")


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
    """主动推送任务"""
    while _state["master_id"] is None:
        await asyncio.sleep(1)

    master_id = _state["master_id"]
    await send_c2c(master_id, "已上线")


@on_message
async def handle(msg: dict):
    """处理主人消息，执行 WOL 相关命令"""
    content = msg.get("content", "").strip().lower()
    msg_id = msg.get("id")
    config = _state["config"]
    reply = None

    # 开机命令
    if content == "开机":
        if not config['target_mac']:
            reply = "未设置 MAC 地址，请先使用 '设置MAC地址 xx:xx:xx:xx:xx:xx'"
        elif not config['target_ip']:
            reply = "未设置 IP，请先使用 '设置IP x.x.x.x'"
        else:
            if check_host(config['target_ip']):
                reply = f"电脑 {config['target_ip']} 已在线"
            elif send_wol(config['target_mac'], config['broadcast_ip'], config['wol_port']):
                reply = f"已发送开机指令"
            else:
                reply = "发送开机指令失败"

    # 状态命令
    elif content == "状态":
        if not config['target_ip']:
            reply = "未设置 IP"
        else:
            online = check_host(config['target_ip'])
            reply = f"电脑 {config['target_ip']} {'在线' if online else '离线'}"

    # 设置 MAC 地址
    elif content.startswith("设置mac"):
        mac = content.replace("设置mac", "").strip()
        if valid_mac(mac):
            config['target_mac'] = mac
            save_config(config)
            reply = f"MAC已设置为: {mac}"
        else:
            reply = "MAC 地址格式错误，正确格式: xx:xx:xx:xx:xx:xx"

    # 设置 IP
    elif content.startswith("设置ip"):
        ip = content.replace("设置ip", "").strip()
        if re.match(r'^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$', ip):
            config['target_ip'] = ip
            save_config(config)
            reply = f"IP已设置为: {ip}"
        else:
            reply = "IP 地址格式错误，正确格式: x.x.x.x"

    # 设置广播地址
    elif content.startswith("设置广播地址"):
        ip = content.replace("设置广播地址", "").strip()
        if re.match(r'^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$', ip):
            config['broadcast_ip'] = ip
            save_config(config)
            reply = f"广播地址已设置为: {ip}"
        else:
            reply = "IP 地址格式错误，正确格式: x.x.x.x"

    # 设置 WOL 端口
    elif content.startswith("设置wol端口"):
        port_str = content.replace("设置wol端口", "").strip()
        try:
            port = int(port_str)
            if 1 <= port <= 65535:
                config['wol_port'] = port
                save_config(config)
                reply = f"WOL 端口已设置为: {port}"
            else:
                reply = "端口号必须在 1-65535 之间"
        except ValueError:
            reply = "端口号必须是数字"

    # 帮助命令
    elif content == "帮助":
        reply = """命令列表：
- 开机：发送开机指令
- 状态：查询电脑状态
- 设置MAC xx:xx:xx:xx:xx:xx：设置MAC
- 设置IP x.x.x.x：设置IP
- 设置广播地址 x.x.x.x：设置广播地址（默认: 255.255.255.255）
- 设置WOL端口 9：设置WOL端口（默认: 9）"""

    else:
        # 未知命令
        reply = f"不存在命令: {content}\n发送 '帮助' 查看可用命令"

    print(f"准备回复: {reply}")
    await send_c2c(_state["master_id"], reply, msg_id)


async def main():
    """程序入口"""
    print("启动...")
    await asyncio.gather(start(), push_task())


if __name__ == "__main__":
    asyncio.run(main())
