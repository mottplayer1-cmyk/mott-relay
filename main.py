import asyncio
import websockets
import os
import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
log = logging.getLogger(__name__)

# session_id -> {"tv": ws, "installer": ws, "tv_buf": [bytes, ...]}
sessions: dict = {}


async def handler(websocket):
    # websockets 11.x uses .path; 12.x+ uses .request.path
    try:
        path = websocket.request.path
    except AttributeError:
        path = websocket.path          # e.g. /ABC123/tv
    parts = path.strip("/").split("/")
    if len(parts) != 2 or parts[1] not in ("tv", "installer"):
        await websocket.close(1008, "Bad path")
        return

    session_id, role = parts[0].upper(), parts[1]
    other = "installer" if role == "tv" else "tv"
    log.info(f"[{session_id}] {role} connected")

    sessions.setdefault(session_id, {"tv_buf": []})
    sessions[session_id][role] = websocket

    # If installer just arrived, flush buffered TV messages (ADB daemon CNXN)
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
            if peer:
                try:
                    await peer.send(message)
                except Exception:
                    pass
            elif role == "tv":
                # Installer not connected yet — buffer first message (ADB CNXN)
                buf = sessions[session_id]["tv_buf"]
                if len(buf) == 0:
                    buf.append(message)
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        sessions.get(session_id, {}).pop(role, None)
        if not sessions.get(session_id, {}).get("tv") and \
           not sessions.get(session_id, {}).get("installer"):
            sessions.pop(session_id, None)
        log.info(f"[{session_id}] {role} disconnected")


async def main():
    port = int(os.environ.get("PORT", 8080))
    log.info(f"MOTT Relay starting on port {port}")
    async with websockets.serve(handler, "0.0.0.0", port):
        await asyncio.Future()


asyncio.run(main())
