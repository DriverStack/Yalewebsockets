"""
Copyright Miantic AV Distribution 2021 - 2025
Author: Miantic Dev Team
Driver: Yale WiFi Home
Create Date: 23-Dec-2025
Last Modified Date: 08-Jan-2026
"""
import asyncio
import json
import socket
import time
from urllib.parse import urlencode

import socketio

host = "0.0.0.0"
port = 5055
yaleurl = "https://websocket.aaecosystem.com/"

driver = None      # writer of the one active driver connection
event_seq = 0      # counts every Yale event, also the ones nobody received
yale = None        # current Yale connection (a dict)


def log(text):
    print(time.strftime("%Y-%m-%d %H:%M:%S"), text, flush=True)


def send(writer, message):
    if writer is None or writer.is_closing():
        return False
    writer.write((json.dumps(message) + "\n").encode())
    return True


def sndsts(writer=None, note=None):
    """Tells the driver whether the Yale connection is up."""
    message = {"type": "cType_ack", "data": {"yaleConnected": bool(yale and yale["connected"])}}
    if note:
        message["message"] = note
    send(writer or driver, message)


def fwdevt(payload):
    global event_seq
    if isinstance(payload, str):
        try:
            payload = json.loads(payload)
        except ValueError:
            pass
    event_seq += 1
    message = {"type": "Rtype", "seq": event_seq, "ts": int(time.time() * 1000), "data": payload}
    delivered = send(driver, message)
    log("Yale event #%d: %s%s" % (event_seq, payload, "" if delivered else " (no driver connected, dropped)"))


async def runyale(state):
    """Keeps the Yale connection up until the credentials are replaced or rejected."""
    creds = state["creds"]
    url = yaleurl + "?" + urlencode({"subscriberID": creds["sub"]})
    headers = {"x-access-token": creds["token"], "x-api-key": creds["key"]}
    delay = 1
    failures = 0

    while yale is state:
        client = socketio.AsyncClient(reconnection=False)
        was_connected = False
        refusal = []                     # reason given by Yale when it refuses the connection

        @client.on("data")
        async def on_data(payload):
            if yale is state:
                fwdevt(payload)

        @client.on("connect_error")
        async def on_connect_error(reason):
            if isinstance(reason, dict):             # sent by the Yale server; network errors arrive as plain text
                refusal.append(reason)

        try:
            await client.connect(url, headers=headers, transports=["websocket"], wait_timeout=10)
            was_connected = True
            failures = 0
            delay = 1
            state["connected"] = True
            log("Yale socket connected")
            sndsts()
            await client.wait()          # returns when the connection is lost
        except Exception as err:
            if refusal:                                          # Yale refused the connection
                reason = str(refusal[-1].get("message", refusal[-1]))
                rejected = True
            else:                                                # network problem or HTTP error: use the deepest error
                cause = err
                while cause.__cause__ or cause.__context__:
                    cause = cause.__cause__ or cause.__context__
                reason = str(cause)
                rejected = getattr(cause, "status", None) in (401, 403)
            failures += 1
            if failures == 1 or failures % 10 == 0:
                log("Yale connection error #%d: %s" % (failures, reason))
            if rejected:
                state["auth_failed"] = True
                log("Yale rejected the credentials")
                send(driver, {"type": "auth_error", "message": reason})
                return
            if failures == 1:
                send(driver, {"type": "error", "message": "Yale connection failed: " + reason})
        finally:
            state["connected"] = False
            try:
                await client.disconnect()
            except Exception:
                pass

        if yale is not state:
            return
        if was_connected:
            log("Yale socket disconnected")
            sndsts(note="Yale socket disconnected")
        await asyncio.sleep(delay)
        delay = min(delay * 2, 10)


def hdlcreds(writer, data):
    global yale
    data = data if isinstance(data, dict) else {}
    creds = {"token": data.get("x-access-token"), "key": data.get("x-api-key"), "sub": data.get("subscriberID")}

    if not all(isinstance(value, str) and value for value in creds.values()):
        log("cType rejected: x-access-token, x-api-key and subscriberID are all required")
        send(writer, {"type": "error", "message": "cType needs x-access-token, x-api-key and subscriberID"})
        return

    # Same credentials as the running connection: keep it
    if yale and yale["creds"] == creds:
        if yale["auth_failed"]:
            send(writer, {"type": "auth_error", "message": "Yale rejected these credentials, send a new access token"})
        else:
            sndsts(writer)
        return

    log("cType received with new credentials, connecting to Yale")
    if yale:
        yale["task"].cancel()
    yale = {"creds": creds, "connected": False, "auth_failed": False}
    yale["task"] = asyncio.ensure_future(runyale(yale))
    sndsts(writer)


def hdlline(writer, line):
    if not line:
        return
    try:
        message = json.loads(line)
    except ValueError:
        log("Invalid JSON from the driver")
        send(writer, {"type": "error", "message": "Invalid JSON"})
        return
    if isinstance(message, dict) and message.get("type") == "cType":
        hdlcreds(writer, message.get("data"))
    else:
        log("Unknown message from the driver")
        send(writer, {"type": "error", "message": "Unknown message"})


async def hdldriver(reader, writer):
    global driver

    # Only one driver connection at a time. A new one replaces the old one.
    if driver is not None and driver is not writer:
        log("New driver connection replaces the previous one")
        driver.close()
    driver = writer
    log("Driver connected from %s" % (writer.get_extra_info("peername"),))

    # Detect a dead driver connection (about 30 seconds)
    sock = writer.get_extra_info("socket")      # the raw operating-system socket
    if sock is not None:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)    # turn on keepalive probes
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 15)  # first probe after 15 s of silence
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 5)  # then one every 5 s
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 3)    # 3 unanswered probes = connection dead

    try:
        while True:
            line = await reader.readline()
            if not line:
                break
            hdlline(writer, line.decode(errors="replace").strip())
    except (ConnectionError, ValueError, OSError) as err:
        log("Driver connection error: %s" % err)
    finally:
        if driver is writer:
            driver = None
            log("Driver disconnected, channel removed")
        writer.close()


async def main():
    server = await asyncio.start_server(hdldriver, host, port)
    log("Listening for the XP driver on %s:%d" % (host, port))
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass