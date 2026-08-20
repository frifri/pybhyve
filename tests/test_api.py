"""Define tests for the REST API."""
import json

import aiohttp
import pytest

from pybhyve import Client
from pybhyve.errors import RequestError

from .const import TEST_USERNAME, TEST_PASSWORD
from .fixtures.api import devices_json


@pytest.mark.asyncio
async def test_api_error(aresponses, event_loop, devices_json):
    aresponses.add(
        "api.orbitbhyve.com",
        "/v1/devices",
        "get",
        aresponses.Response(text="", status=500),
    )

    async with aiohttp.ClientSession(loop=event_loop) as session:
        client = Client(TEST_USERNAME, TEST_PASSWORD, None, session, None)

        with pytest.raises(RequestError):
            await client.devices


@pytest.mark.asyncio
async def test_get_devices(aresponses, event_loop, devices_json):
    aresponses.add(
        "api.orbitbhyve.com",
        "/v1/devices",
        "get",
        aresponses.Response(text=json.dumps(devices_json), status=200),
    )

    async with aiohttp.ClientSession(loop=event_loop) as session:
        client = Client(TEST_USERNAME, TEST_PASSWORD, None, session, None)

        devices = await client.devices
        assert len(devices) == 2


@pytest.mark.asyncio
async def test_get_device_status(aresponses, event_loop, devices_json):
    aresponses.add(
        "api.orbitbhyve.com",
        "/v1/devices",
        "get",
        aresponses.Response(text=json.dumps(devices_json), status=200),
    )

    async with aiohttp.ClientSession(loop=event_loop) as session:
        client = Client(TEST_USERNAME, TEST_PASSWORD, None, session, None)

        status = await client.get_device_status("5ae3c7884f0c72d7d626ba06")
        assert status is not None
        assert status == devices_json[1]["status"]
        assert status["watering_status"] is None


@pytest.mark.parametrize("stop_event", ["watering_complete", "device_idle"])
@pytest.mark.asyncio
async def test_websocket_updates_watering_status(
    aresponses, event_loop, devices_json, stop_event
):
    aresponses.add(
        "api.orbitbhyve.com",
        "/v1/devices",
        "get",
        aresponses.Response(text=json.dumps(devices_json), status=200),
    )

    device_id = "5ae3c7884f0c72d7d626ba06"
    async with aiohttp.ClientSession(loop=event_loop) as session:
        client = Client(TEST_USERNAME, TEST_PASSWORD, None, session, None)
        await client.get_device_status(device_id)

        await client._async_ws_handler(  # pylint: disable=protected-access
            {
                "event": "watering_in_progress_notification",
                "device_id": device_id,
                "program": "a",
                "current_station": 1,
                "run_time": 14,
                "started_watering_station_at": "2020-01-09T20:29:59.000Z",
            }
        )

        status = await client.get_device_status(device_id)
        assert status is not None
        assert status["watering_status"] == {
            "current_station": 1,
            "program": "a",
            "run_time": 14,
            "started_watering_station_at": "2020-01-09T20:29:59.000Z",
            "stations": [{"station": 1, "run_time": 14}],
        }

        await client._async_ws_handler(  # pylint: disable=protected-access
            {"event": stop_event, "device_id": device_id}
        )

        status = await client.get_device_status(device_id)
        assert status is not None
        assert status["watering_status"] is None
