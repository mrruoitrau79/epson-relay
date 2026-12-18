import os
import aiohttp
from aiohttp import web

PORT = int(os.environ.get("PORT", "8765"))
TOKEN = os.environ.get("RELAY_TOKEN", "LOGICO2026")

bridges = {}   # dev_id -> WebSocketResponse
clients = {}   # dev_id -> set[WebSocketResponse]


async def status_handler(request):
    return web.json_response({
        "status": "ok",
        "online_bridges": list(bridges.keys()),
    })


async def ws_handler(request):
    role = request.query.get("role", "").strip().lower()
    dev_id = (request.query.get("id") or request.query.get("device_id") or "").strip()
    token = request.query.get("token", "").strip()

    if token != TOKEN:
        print(f"[REJECT 403] Sai token: '{token}' (id={dev_id}, role={role})")
        return web.Response(status=403, text="Invalid token")

    if not dev_id or role not in ("esp", "esp32", "bridge", "client", "pc"):
        print(f"[REJECT 400] Tham so khong hop le: role='{role}', id='{dev_id}'")
        return web.Response(status=400, text="Missing or invalid role/id")

    ws = web.WebSocketResponse(heartbeat=25)
    await ws.prepare(request)

    if role in ("esp", "esp32", "bridge"):
        old = bridges.get(dev_id)
        if old and not old.closed:
            await old.close()
        bridges[dev_id] = ws
        print(f"[ESP ONLINE] {dev_id} (tu {request.remote})")
        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.BINARY:
                    data = msg.data
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    data = msg.data.encode("utf-8")
                else:
                    continue
                for cli in list(clients.get(dev_id, set())):
                    if not cli.closed:
                        await cli.send_bytes(data)
        finally:
            if bridges.get(dev_id) is ws:
                bridges.pop(dev_id, None)
            print(f"[ESP OFFLINE] {dev_id}")
    else:
        clients.setdefault(dev_id, set()).add(ws)
        online = dev_id in bridges
        print(f"[PC CONNECTED] -> {dev_id} (ESP online={online})")
        try:
            async for msg in ws:
                if msg.type == aiohttp.WSMsgType.BINARY:
                    data = msg.data
                elif msg.type == aiohttp.WSMsgType.TEXT:
                    data = msg.data.encode("utf-8")
                else:
                    continue
                br = bridges.get(dev_id)
                if br and not br.closed:
                    await br.send_bytes(data)
        finally:
            clients.get(dev_id, set()).discard(ws)
            print(f"[PC DISCONNECTED] <- {dev_id}")

    return ws


app = web.Application()
app.router.add_get("/", status_handler)
app.router.add_get("/status", status_handler)
app.router.add_get("/ws", ws_handler)

if __name__ == "__main__":
    print(f"Epson Cloud Relay running on 0.0.0.0:{PORT} (token={TOKEN})")
    web.run_app(app, host="0.0.0.0", port=PORT)