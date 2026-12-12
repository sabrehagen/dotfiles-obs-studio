#!/usr/bin/python3
"""Repair container device nodes and reopen OBS inputs after USB hotplug.

Run as root inside the desktop container. Only cameras explicitly listed in
the JSON configuration are managed. OBS must expose its local WebSocket API.
"""

import argparse
import asyncio
import fcntl
import grp
import json
import logging
import os
from pathlib import Path
import stat
import subprocess

import websockets


def usb_identity(device):
    for parent in [device.resolve(), *device.resolve().parents]:
        if (parent / "idVendor").exists() and (parent / "serial").exists():
            return (parent / "serial").read_text().strip(), (
                parent / "devnum"
            ).read_text().strip()
    return None, None


def discover():
    cameras, microphones = {}, {}
    for entry in Path("/sys/class/video4linux").glob("video*"):
        try:
            if (entry / "index").read_text().strip() != "0":
                continue
            serial, generation = usb_identity(entry / "device")
            generation = f"{generation}:{entry.stat().st_ino}"
            major, minor = map(int, (entry / "dev").read_text().split(":"))
            if serial:
                cameras[serial] = (generation, major, minor)
        except (OSError, ValueError):
            continue  # sysfs entries can disappear during enumeration
    for entry in Path("/sys/class/sound").glob("card[0-9]*"):
        try:
            serial, generation = usb_identity(entry / "device")
            generation = f"{generation}:{entry.stat().st_ino}"
            card_id = (Path("/proc/asound") / entry.name / "id").read_text().strip()
            if serial:
                microphones[serial] = (generation, card_id)
        except OSError:
            continue
    return cameras, microphones


def repair_node(serial, identity):
    path = Path("/dev") / ("brio-" + serial)
    device = os.makedev(*identity[1:])
    try:
        current = path.lstat()
        valid = stat.S_ISCHR(current.st_mode) and current.st_rdev == device
    except FileNotFoundError:
        valid = False
    if not valid:
        path.unlink(missing_ok=True)
        os.mknod(path, stat.S_IFCHR | 0o660, device)
    os.chmod(path, 0o660)  # mknod's mode is affected by the process umask
    os.chown(path, 0, grp.getgrnam("video").gr_gid)
    return str(path)


async def request(socket, name, data=None):
    await socket.send(json.dumps({"op": 6, "d": {
        "requestType": name, "requestId": name, "requestData": data or {}
    }}))
    while True:
        reply = json.loads(await asyncio.wait_for(socket.recv(), 10))
        if reply["op"] == 7:
            result = reply["d"]
            if not result["requestStatus"]["result"]:
                raise RuntimeError(result)
            return result.get("responseData", {})


async def reconnect(config, identities):
    async with websockets.connect(config.get("websocket", "ws://127.0.0.1:4455")) as ws:
        await asyncio.wait_for(ws.recv(), 5)
        await ws.send(json.dumps({"op": 1, "d": {"rpcVersion": 1, "eventSubscriptions": 0}}))
        identified = json.loads(await asyncio.wait_for(ws.recv(), 5))
        if identified["op"] != 2:
            raise RuntimeError("OBS WebSocket identification failed")
        inputs = (await request(ws, "GetInputList"))["inputs"]
        names = {item["inputName"] for item in inputs}
        if any(settings["input"] not in names for settings in config["cameras"].values()):
            return False  # the user may have selected another collection
        paths = {serial: repair_node(serial, identity[0])
                 for serial, identity in identities.items()}
        # Stop both inputs before starting either: a replug must reset the
        # capture timing for the pair, not just the reconnected camera.
        for settings in config["cameras"].values():
            await request(ws, "SetInputSettings", {
                "inputName": settings["input"], "inputSettings": {"device_id": ""}, "overlay": True
            })
        # OBS applies source updates on its video thread. Give that thread time
        # to close both devices before restoring paths, or updates can coalesce.
        await asyncio.sleep(0.25)
        for serial, settings in config["cameras"].items():
            path = paths[serial]
            zoom = settings.get("zoom")
            if zoom is not None:
                subprocess.run(["v4l2-ctl", "-d", path, "--set-ctrl",
                                f"zoom_absolute={zoom}"], check=True, timeout=5,
                               stdout=subprocess.DEVNULL)
        for serial, settings in config["cameras"].items():
            name, path = settings["input"], paths[serial]
            await request(ws, "SetInputSettings", {
                "inputName": name, "inputSettings": {
                    "device_id": path, "buffering": False,
                    "auto_reset": True, "timeout_frames": 30
                }, "overlay": True
            })
            logging.info("Reopened %s on %s (%s)", name, path, identities[serial][0])
        for serial, settings in config["cameras"].items():
            microphone = identities[serial][1]
            if microphone and settings.get("microphone") in names:
                name = settings["microphone"]
                for device in ["", "hw:CARD=" + microphone[1] + ",DEV=0"]:
                    await request(ws, "SetInputSettings", {
                        "inputName": name, "inputSettings": {"device_id": device}, "overlay": True
                    })
                logging.info("Reopened %s (%s)", name, microphone)
        logging.info("Camera pair recovery complete")
        return True


async def watch(config_path):
    applied, previous, stable = None, None, 0
    while True:
        config = json.loads(config_path.read_text())
        for serial in config["cameras"]:
            if not serial.isalnum():
                raise ValueError("Camera serials must be alphanumeric")
        cameras, microphones = discover()
        identity = {serial: (cameras.get(serial), microphones.get(serial) if settings.get("microphone") else None)
                    for serial, settings in config["cameras"].items()}
        if previous != identity:
            logging.info("USB pair state: %s", identity)
            previous, stable, applied = identity, 0, None
        stable += 1
        if all(value[0] for value in identity.values()) and stable >= 3 and applied != identity:
            try:
                if await reconnect(config, identity):
                    applied = identity
            except Exception as error:
                logging.warning("Camera pair recovery pending: %s", error)
                stable = -3  # retry after a few seconds, without restart loops
        await asyncio.sleep(1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    with open("/run/obs-camera-recovery.lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            asyncio.run(watch(args.config))
        except KeyboardInterrupt:
            logging.info("Recovery watcher stopped")


if __name__ == "__main__":
    main()
