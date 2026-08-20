"""Define an object to interact with the REST API."""

import logging
import re
import time

from asyncio import ensure_future

from .const import (
    API_HOST,
    API_POLL_PERIOD,
    DEVICES_PATH,
    DEVICE_HISTORY_PATH,
    EVENT_DEVICE_IDLE,
    EVENT_WATERING_COMPLETE,
    EVENT_WATERING_IN_PROGRESS,
    TIMER_PROGRAMS_PATH,
    LOGIN_PATH,
    WS_HOST,
)
from .errors import RequestError
from .websocket import OrbitWebsocket

_LOGGER = logging.getLogger(__name__)


class Client:
    """Define the API object."""

    def __init__(
        self, username: str, password: str, loop, session, async_callback
    ) -> None:
        """Initialize."""
        self._username: str = username
        self._password: int = password
        self._ws_url: str = WS_HOST
        self._token: str = None

        self._websocket = None
        self._loop = loop
        self._session = session
        self._async_callback = async_callback

        self._devices = []
        self._last_poll_devices = 0

        self._timer_programs = []
        self._last_poll_programs = 0

        self._device_histories = dict()
        self._last_poll_device_histories = 0

    async def _request(
        self, method: str, endpoint: str, params: dict = None, json: dict = None
    ) -> list:
        """Make a request against the API."""
        url: str = f"{API_HOST}{endpoint}"

        if not params:
            params = {}

        headers = {
            "Accept": "application/json, text/plain, */*",
            "Host": re.sub("https?://", "", API_HOST),
            "Content-Type": "application/json; charset=utf-8;",
            "Referer": API_HOST,
            "Orbit-Session-Token": self._token or "",
        }
        headers["User-Agent"] = (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/72.0.3626.81 Safari/537.36"
        )

        async with self._session.request(
            method, url, params=params, headers=headers, json=json
        ) as resp:
            try:
                resp.raise_for_status()
                return await resp.json(content_type=None)
            except Exception as err:
                raise RequestError(f"Error requesting data from {url}: {err}")

    async def _refresh_devices(self, force_update=False):
        now = time.time()
        if force_update:
            _LOGGER.info("Forcing device refresh")
        elif now - self._last_poll_devices < API_POLL_PERIOD:
            return

        self._devices = await self._request(
            "get", DEVICES_PATH, params={"t": str(time.time())}
        )

        self._last_poll_devices = now

    async def _refresh_timer_programs(self, force_update=False):
        now = time.time()
        if force_update:
            _LOGGER.debug("Forcing device refresh")
        elif now - self._last_poll_programs < API_POLL_PERIOD:
            return

        self._timer_programs = await self._request(
            "get", TIMER_PROGRAMS_PATH, params={"t": str(time.time())}
        )
        self._last_poll_programs = now

    async def _refresh_device_history(self, device_id, force_update=False):
        now = time.time()
        if force_update:
            _LOGGER.info("Forcing refresh of device history %s", device_id)
        elif now - self._last_poll_device_histories < API_POLL_PERIOD:
            return

        device_history = await self._request(
            "get",
            DEVICE_HISTORY_PATH.format(device_id),
            params={"t": str(time.time()), "page": str(1), "per-page": str(10),},
        )

        self._device_histories.update({device_id: device_history})

        self._last_poll_device_histories = now

    def _update_watering_status(self, data):
        """Update cached watering status from a websocket event."""
        if not isinstance(data, dict):
            return

        event = data.get("event")
        if event not in (
            EVENT_DEVICE_IDLE,
            EVENT_WATERING_COMPLETE,
            EVENT_WATERING_IN_PROGRESS,
        ):
            return

        device_id = data.get("device_id")
        if not device_id:
            return

        for device in self._devices:
            if device.get("id") != device_id:
                continue

            status = device.get("status")
            if not isinstance(status, dict):
                status = {}
                device["status"] = status
            if event != EVENT_WATERING_IN_PROGRESS:
                status["watering_status"] = None
                return

            current_station = data.get("current_station")
            run_time = data.get("run_time")
            stations = data.get("stations") or []
            if not stations and current_station is not None and run_time is not None:
                stations = [{"station": current_station, "run_time": run_time}]

            status["watering_status"] = {
                "current_station": current_station,
                "program": data.get("program"),
                "run_time": run_time,
                "started_watering_station_at": data.get(
                    "started_watering_station_at"
                ),
                "stations": stations,
            }
            return

    async def _async_ws_handler(self, data):
        """Process incoming websocket message."""
        self._update_watering_status(data)
        if self._async_callback:
            ensure_future(self._async_callback(data))

    async def login(self) -> bool:
        """Log in with username & password and save the token."""
        url: str = f"{API_HOST}{LOGIN_PATH}"
        json = {"session": {"email": self._username, "password": self._password}}

        async with self._session.request("post", url, json=json) as resp:
            try:
                resp.raise_for_status()
                response = await resp.json(content_type=None)
                _LOGGER.debug("Logged in")
                self._token = response["orbit_session_token"]

            except Exception as err:
                raise RequestError(f"Error requesting data from {url}: {err}")

        if self._token is None:
            return False

        self._websocket = OrbitWebsocket(
            token=self._token,
            loop=self._loop,
            session=self._session,
            url=self._ws_url,
            async_callback=self._async_ws_handler,
        )
        self._websocket.start()
        return True

    async def stop(self):
        """Stop the websocket."""
        if self._websocket is not None:
            await self._websocket.stop()

    @property
    async def devices(self):
        """Get all devices."""
        await self._refresh_devices()
        return self._devices

    @property
    async def timer_programs(self):
        """Get timer programs."""
        await self._refresh_timer_programs()
        return self._timer_programs

    async def get_device(self, device_id, force_update=False):
        """Get device by id."""
        await self._refresh_devices(force_update=force_update)
        for device in self._devices:
            if device.get("id") == device_id:
                return device
        return None

    async def get_device_status(self, device_id, force_update=False):
        """Get device status by id."""
        device = await self.get_device(device_id, force_update=force_update)
        if device is None:
            return None
        return device.get("status")

    async def get_device_history(self, device_id, force_update=False):
        """Get device watering history by id."""
        await self._refresh_device_history(device_id, force_update=force_update)
        return self._device_histories.get(device_id)

    async def update_program(self, program_id, program):
        """Update the state of a program"""
        path = "{0}/{1}".format(TIMER_PROGRAMS_PATH, program_id)
        json = {"sprinkler_timer_program": program}
        await self._request("put", path, json=json)

    async def send_message(self, payload):
        """Send a message via the websocket"""
        await self._websocket.send(payload)
