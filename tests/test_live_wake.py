"""Tests for waking the feeder from the go2rtc add-on."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

from homeassistant.components.image import Image
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er, issue_registry as ir
from homeassistant.setup import async_setup_component
import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.birdbuddy import camera as camera_module, live_view, live_wake
from custom_components.birdbuddy.camera import BirdBuddyLiveCamera
from custom_components.birdbuddy.const import DOMAIN
from custom_components.birdbuddy.device import BirdBuddyDevice
from custom_components.birdbuddy.live_wake import (
    DATA_WAKE,
    LivePictureView,
    LiveWakeView,
    async_check_stream,
    async_count_viewers,
    async_wake_token,
    stream_line,
    stream_name,
)

_FEEDER_ID = "12345678-aaaa-bbbb-cccc-ddddeeeeffff"
_NAME = stream_name(_FEEDER_ID)
_CONFIG = {"wssUrl": "wss://example.invalid/?X-Amz-ClientId=v", "iceServers": []}


class _Client:
    """A Bird Buddy client whose feeder starts right away."""

    def __init__(self) -> None:
        """Start without calls."""
        self.calls = []
        self.failed = None

    async def _make_request(self, query, variables=None):
        """Answer one request."""
        operation = query.split()[1].split("(")[0]
        self.calls.append(operation)
        if self.failed:
            return {
                "field": {
                    "__typename": "WatchingFailedResult",
                    "failedReason": self.failed,
                }
            }
        return {
            "field": {
                "state": "ACTIVE",
                "watching": {"state": "ACTIVE", "webRtcConfig": _CONFIG},
            }
        }


@pytest.fixture(autouse=True)
def fast(monkeypatch):
    """Shorten every wait, and skip state writes."""
    monkeypatch.setattr(live_view, "POLL_SECONDS", 0)
    monkeypatch.setattr(camera_module, "IDLE_SECONDS", 0.02)
    monkeypatch.setattr(camera_module, "KEEP_SECONDS", 0.02)
    monkeypatch.setattr(camera_module, "VIEWER_CHECK_SECONDS", 0.02)
    monkeypatch.setattr(BirdBuddyLiveCamera, "async_write_ha_state", MagicMock())


@pytest.fixture
def client():
    """Return a stand-in Bird Buddy client."""
    return _Client()


@pytest.fixture
async def camera(hass, client):
    """Return a camera with a stand-in relay."""
    device = BirdBuddyDevice(
        {"__typename": "FeederForOwner", "id": _FEEDER_ID, "name": "BB"}
    )
    camera = BirdBuddyLiveCamera(hass, device, MagicMock(client=client))
    camera.hass = hass
    camera._relay = MagicMock(
        start=AsyncMock(return_value="ws://127.0.0.1:1/x"), stop=AsyncMock()
    )
    return camera


def _viewers(count):
    """Build the add-on's answer for a number of viewers."""
    return {_NAME: {"producers": [], "consumers": [{}] * count or None}}


async def test_wake_and_stop_after_last_viewer(camera, client, addon_streams):
    """The view stays up while somebody watches, and stops once they left."""
    addon_streams.return_value = _viewers(0)
    source = await camera.async_wake()
    assert source.startswith("webrtc:ws://127.0.0.1:1/x#format=kinesis")

    addon_streams.return_value = _viewers(1)
    await asyncio.sleep(0.15)
    assert "stop" not in client.calls

    addon_streams.return_value = _viewers(0)
    await asyncio.sleep(0.2)
    assert client.calls[-1] == "stop"
    assert not camera.is_streaming


async def test_wake_again_reuses_view(camera, client, addon_streams):
    """A reconnecting go2rtc, or a second one at the same time, shares the view."""
    addon_streams.return_value = _viewers(1)
    first, second = await asyncio.gather(camera.async_wake(), camera.async_wake())
    assert first == second == await camera.async_wake()
    assert client.calls.count("start") == 1
    await camera._shut_down()
    assert client.calls[-1] == "stop"


async def test_rest_until_viewers_left(camera, client, addon_streams, monkeypatch):
    """After the time limit, a viewer that stays connected cannot wake the feeder."""
    monkeypatch.setattr(camera_module, "MAX_VIEW_SECONDS", 0.03)
    monkeypatch.setattr(camera_module, "REST_SECONDS", 0.05)
    addon_streams.return_value = _viewers(1)
    await camera.async_wake()
    await asyncio.sleep(0.1)
    assert client.calls[-1] == "stop"

    await asyncio.sleep(0.1)
    with pytest.raises(HomeAssistantError, match="battery"):
        await camera.async_wake()
    assert client.calls.count("start") == 1

    addon_streams.return_value = _viewers(0)
    await camera.async_wake()
    assert client.calls.count("start") == 2
    await camera._shut_down()


async def test_no_wake_without_viewer_count(camera, client):
    """Without a way to see who is watching, the feeder is left alone."""
    with pytest.raises(HomeAssistantError, match="who is watching"):
        await camera.async_wake()
    assert client.calls == []


async def test_one_screen_at_a_time(camera, client, addon_streams):
    """The add-on does not take over a view that is open in Home Assistant."""
    addon_streams.return_value = _viewers(0)
    camera._viewer = "browser"
    with pytest.raises(HomeAssistantError, match="another screen"):
        await camera.async_wake()
    assert client.calls == []


async def test_failed_wake_lets_go(camera, client, addon_streams):
    """A feeder that does not start leaves the camera ready for the next try."""
    addon_streams.return_value = _viewers(0)
    client.failed = "DEEP_SLEEP"
    with pytest.raises(HomeAssistantError, match="asleep"):
        await camera.async_wake()
    assert camera._viewer is None


async def test_count_viewers(hass, addon_streams):
    """An unknown stream is not the same as a stream without viewers."""
    assert await async_count_viewers(hass, _NAME) is None
    addon_streams.return_value = {}
    assert await async_count_viewers(hass, _NAME) is None
    addon_streams.return_value = {_NAME: None}
    assert await async_count_viewers(hass, _NAME) == 0
    addon_streams.return_value = _viewers(2)
    assert await async_count_viewers(hass, _NAME) == 2


async def test_token_is_stable(hass):
    """Each feeder keeps its own token."""
    entry = MockConfigEntry(domain=DOMAIN, data={"email": "e"})
    entry.add_to_hass(hass)
    token = async_wake_token(hass, entry, "f1")
    assert async_wake_token(hass, entry, "f1") == token
    assert async_wake_token(hass, entry, "f2") != token
    assert entry.data["email"] == "e"


async def test_missing_stream_issue(hass, addon_streams):
    """The line to add is shown only while the add-on lacks the stream."""
    hass.http = MagicMock(server_port=8123, ssl_certificate=None)
    issues = ir.async_get(hass)
    issue = (DOMAIN, f"go2rtc_stream_missing_{_FEEDER_ID}")

    await async_check_stream(hass, _FEEDER_ID, "BB", "t")
    assert issues.async_get_issue(*issue) is None

    addon_streams.return_value = {}
    await async_check_stream(hass, _FEEDER_ID, "BB", "t")
    placeholders = issues.async_get_issue(*issue).translation_placeholders or {}
    assert placeholders["line"] == (
        "birdbuddy_live_12345678: echo:curl -sf -m 90 "
        "http://127.0.0.1:8123/api/birdbuddy/live/t"
    )

    addon_streams.return_value = _viewers(0)
    await async_check_stream(hass, _FEEDER_ID, "BB", "t")
    assert issues.async_get_issue(*issue) is None


def test_stream_line_https():
    """Home Assistant's own certificate does not name 127.0.0.1."""
    hass = MagicMock()
    hass.http = MagicMock(server_port=443, ssl_certificate="cert")
    assert "curl -sfk -m 90 https://127.0.0.1:443/" in stream_line(hass, "f", "t")


async def test_view(hass, hass_client_no_auth, monkeypatch, caplog):
    """The address answers this machine only, and only with a known token."""
    await async_setup_component(hass, DOMAIN, {})
    camera = MagicMock(async_wake=AsyncMock(return_value="webrtc:x"))
    hass.data[DATA_WAKE]["t"] = camera
    http = await hass_client_no_auth()

    response = await http.get(LiveWakeView.path("t"))
    assert (response.status, await response.text()) == (200, "webrtc:x")
    assert (await http.get(LiveWakeView.path("wrong"))).status == 404

    camera.async_wake.side_effect = HomeAssistantError("asleep")
    response = await http.get(LiveWakeView.path("t"))
    assert (response.status, await response.text()) == (503, "asleep")
    await http.get(LiveWakeView.path("t"))
    warnings = [r for r in caplog.records if "did not open" in r.getMessage()]
    assert [r.levelname for r in warnings].count("WARNING") == 1

    monkeypatch.setattr(live_wake, "is_cloud_connection", lambda hass: True)
    assert (await http.get(LiveWakeView.path("t"))).status == 404


@pytest.mark.parametrize("remote", ["192.168.1.5", "", None])
def test_view_refuses_other_machines(hass, remote):
    """Only loopback addresses count as this machine."""
    assert not live_wake._is_local(hass, MagicMock(remote=remote))


async def test_picture_view(hass, hass_client_no_auth, camera, client, monkeypatch):
    """The still picture outlives its address, stays local, and wakes nothing."""
    assert await async_setup_component(hass, "http", {})
    hass.data[DATA_WAKE] = {"token": camera}
    hass.http.register_view(LivePictureView())
    http = await hass_client_no_auth()
    path = f"/api/birdbuddy/picture/{_NAME}"
    # Scrypted shows "No Response" without a picture, so there always is one
    assert (await http.get(path)).content_type == "image/svg+xml"

    er.async_get(hass).async_get_or_create(
        "image", DOMAIN, f"{_FEEDER_ID}-recent-image"
    )
    get_image = AsyncMock(return_value=Image("image/jpeg", b"bird"))
    monkeypatch.setattr(camera_module, "async_get_image", get_image)
    response = await http.get(path)
    assert (response.content_type, await response.read()) == ("image/jpeg", b"bird")

    get_image.side_effect = HomeAssistantError
    assert await (await http.get(path)).read() == b"bird"
    assert (await http.get("/api/birdbuddy/picture/other")).status == 404

    monkeypatch.setattr(live_wake, "_is_local", lambda *_: False)
    assert (await http.get(path)).status == 404
    assert client.calls == []
