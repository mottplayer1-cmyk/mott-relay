import asyncio
import websockets
import os
import logging
import json
import http

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger(__name__)

# session_id -> {"tv": ws, "installer": ws, "tv_buf": [], "tv_cnxn_seen": bool}
sessions: dict = {}


APK_PATH = os.path.join(os.path.dirname(__file__), "MottConnect.apk")
_apk_cache: bytes | None = None

def _load_apk() -> bytes | None:
    global _apk_cache
    if _apk_cache is None and os.path.exists(APK_PATH):
        with open(APK_PATH, "rb") as f:
            _apk_cache = f.read()
    return _apk_cache


async def process_request(path, headers):
    """HTTP GET /status/SESSIONID  →  JSON
       HTTP GET /apk               →  MottConnect.apk"""
    if path in ("/apk", "/MottConnect.apk", "/apk/"):
        apk = _load_apk()
        if apk is None:
            return http.HTTPStatus.NOT_FOUND, [], b"APK not found"
        return http.HTTPStatus.OK, [
            ("Content-Type",                "application/vnd.android.package-archive"),
            ("Content-Disposition",         'attachment; filename="MottConnect.apk"'),
            ("Content-Length",              str(len(apk))),
            ("Access-Control-Allow-Origin", "*"),
        ], apk

    if path.startswith("/status/"):
        parts = path.strip("/").split("/")
        if len(parts) == 2:
            session_id = parts[1].upper()
            sess = sessions.get(session_id, {})
            status = {
                "tv":           bool(sess.get("tv")),
                "installer":    bool(sess.get("installer")),
                "tv_cnxn_seen": bool(sess.get("tv_cnxn_seen", False)),
            }
            body = json.dumps(status).encode()
            return http.HTTPStatus.OK, [
                ("Content-Type",                "application/json"),
                ("Access-Control-Allow-Origin", "*"),
            ], body
    return None


async def handler(websocket):
    try:
        path = websocket.request.path
    except AttributeError:
        path = websocket.path
    parts = path.strip("/").split("/")
    if len(parts) != 2 or parts[1] not in ("tv", "installer"):
        await websocket.close(1008, "Bad path")
        return

    session_id, role = parts[0].upper(), parts[1]
    other = "installer" if role == "tv" else "tv"
    log.info(f"[{session_id}] {role} connected")

    sessions.setdefault(session_id, {"tv_buf": [], "tv_cnxn_seen": False})
    sessions[session_id][role] = websocket

    # Flush buffered TV CNXN to late-arriving installer
    if role == "installer":
        for msg in sessions[session_id]["tv_buf"]:
            try:
                await websocket.send(msg)
            except Exception:
                pass
        sessions[session_id]["tv_buf"].clear()

    try:
        async for message in websocket:
            peer = sessions.get(session_id, {}).get(other)
            if role == "tv":
                sessions[session_id]["tv_cnxn_seen"] = True
            if peer:
                try:
                    await peer.send(message)
                except Exception:
                    pass
            elif role == "tv":
                buf = sessions[session_id]["tv_buf"]
                if len(buf) == 0:
                    buf.append(message)
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        sessions.get(session_id, {}).pop(role, None)
        # Reset TV state on disconnect so bridge re-waits on reconnect
        if role == "tv" and session_id in sessions:
            sessions[session_id]["tv_cnxn_seen"] = False
            sessions[session_id]["tv_buf"].clear()
        if not sessions.get(session_id, {}).get("tv") and \
           not sessions.get(session_id, {}).get("installer"):
            sessions.pop(session_id, None)
        log.info(f"[{session_id}] {role} disconnected")


async def main():
    port = int(os.environ.get("PORT", 8080))
    log.info(f"MOTT Relay starting on port {port}")
    async with websockets.serve(handler, "0.0.0.0", port,
                                process_request=process_request):
        await asyncio.Future()


asyncio.run(main())
