"""Lets the go2rtc add-on start the live view when somebody opens its stream.

go2rtc runs a command each time a viewer opens a stream with an ``echo:`` source, and
plays whatever address the command prints. The command calls the view below, which
starts the feeder's live view and answers with its address. This gives programs that
only speak RTSP, such as Scrypted, a stream that wakes the feeder on demand.

This is about the go2rtc add-on, not the go2rtc that Home Assistant runs itself.
"""

from __future__ import annotations

import hashlib
import hmac
from http import HTTPStatus
from ipaddress import ip_address
import logging
import secrets
from typing import TYPE_CHECKING

from aiohttp import ClientError, ClientTimeout, web
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import issue_registry as ir
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.http import KEY_HASS, HomeAssistantView
from homeassistant.helpers.network import is_cloud_connection
from homeassistant.util.hass_dict import HassKey

from .const import DOMAIN, LOGGER

if TYPE_CHECKING:
    from .camera import BirdBuddyLiveCamera

# The add-on shares the host's network, so it is reachable here without a password.
ADDON_URL = "http://127.0.0.1:1984"
CONF_WAKE_SECRET = "wake_secret"  # the key's name, not a secret
DOCS_URL = (
    "https://github.com/tdawgtimmy/ha-birdbuddy#apple-home-and-other-rtsp-viewers"
)
ISSUE_STREAM_MISSING = "go2rtc_stream_missing"
_PATH = "/api/birdbuddy/live"
_PICTURE_PATH = "/api/birdbuddy/picture"
# Longer than the feeder may take to start, so that go2rtc gets to see the answer
_COMMAND_SECONDS = 90

DATA_WAKE: HassKey[dict[str, BirdBuddyLiveCamera]] = HassKey(f"{DOMAIN}_wake")


@callback
def async_setup_wake(hass: HomeAssistant) -> None:
    """Register the address that the go2rtc add-on calls."""
    cameras: dict[str, BirdBuddyLiveCamera] = {}
    hass.data[DATA_WAKE] = cameras
    hass.http.register_view(LiveWakeView())
    hass.http.register_view(LivePictureView())


@callback
def async_wake_token(hass: HomeAssistant, entry: ConfigEntry, feeder_id: str) -> str:
    """Return the feeder's token, which stays the same across restarts.

    Args:
        hass: The Home Assistant instance.
        entry: The config entry that keeps the secret the token is made from.
        feeder_id: The feeder the token wakes.

    Returns:
        The token.
    """
    if not (secret := entry.data.get(CONF_WAKE_SECRET)):
        secret = secrets.token_hex(32)
        hass.config_entries.async_update_entry(
            entry, data={**entry.data, CONF_WAKE_SECRET: secret}
        )
    return hmac.new(secret.encode(), feeder_id.encode(), hashlib.sha256).hexdigest()


def stream_name(feeder_id: str) -> str:
    """Return the name of the feeder's stream in the go2rtc add-on."""
    return f"birdbuddy_live_{feeder_id.replace('-', '')[:8]}"


@callback
def stream_line(hass: HomeAssistant, feeder_id: str, token: str) -> str:
    """Return the line to add under ``streams:`` in the add-on's settings."""
    scheme, insecure = ("https", "k") if hass.http.ssl_certificate else ("http", "")
    return (
        f"{stream_name(feeder_id)}: echo:curl -sf{insecure} -m {_COMMAND_SECONDS} "
        f"{scheme}://127.0.0.1:{hass.http.server_port}{LiveWakeView.path(token)}"
    )


async def async_count_viewers(hass: HomeAssistant, name: str) -> int | None:
    """Ask the go2rtc add-on how many viewers a stream has.

    A viewer that is still waiting for the stream to start is not counted.

    Args:
        hass: The Home Assistant instance.
        name: The name of the stream.

    Returns:
        The number of viewers, or None if go2rtc did not answer or has no such stream.
    """
    streams = await _async_streams(hass)
    if streams is None or name not in streams:
        return None
    return len((streams[name] or {}).get("consumers") or [])


async def async_check_stream(
    hass: HomeAssistant, feeder_id: str, feeder_name: str, token: str
) -> None:
    """Show the line to add while the add-on runs without the feeder's stream."""
    streams = await _async_streams(hass)
    if streams is None or stream_name(feeder_id) in streams:
        async_clear_stream_issue(hass, feeder_id)
        return
    ir.async_create_issue(
        hass,
        DOMAIN,
        f"{ISSUE_STREAM_MISSING}_{feeder_id}",
        is_fixable=False,
        severity=ir.IssueSeverity.WARNING,
        translation_key=ISSUE_STREAM_MISSING,
        translation_placeholders={
            "feeder": feeder_name,
            "line": stream_line(hass, feeder_id, token),
        },
        learn_more_url=DOCS_URL,
    )


@callback
def async_clear_stream_issue(hass: HomeAssistant, feeder_id: str) -> None:
    """Take back the request to add the feeder's stream."""
    ir.async_delete_issue(hass, DOMAIN, f"{ISSUE_STREAM_MISSING}_{feeder_id}")


async def _async_streams(hass: HomeAssistant) -> dict | None:
    """Return the add-on's streams, or None if it does not answer."""
    try:
        async with async_get_clientsession(hass).get(
            f"{ADDON_URL}/api/streams", timeout=ClientTimeout(total=5)
        ) as response:
            response.raise_for_status()
            streams = await response.json(content_type=None)
    except (ClientError, TimeoutError, ValueError) as err:
        LOGGER.debug("The go2rtc add-on did not answer: %s", type(err).__name__)
        return None
    return streams if isinstance(streams, dict) else None


def _is_local(hass: HomeAssistant, request: web.Request) -> bool:
    """Tell whether a request comes from this machine and not through the cloud."""
    try:
        return ip_address(request.remote or "").is_loopback and not (
            is_cloud_connection(hass)
        )
    except ValueError:
        return False


class LiveWakeView(HomeAssistantView):
    """Starts a live view and answers with its address, for this machine only."""

    url = f"{_PATH}/{{token}}"
    name = "api:birdbuddy:live"
    # go2rtc cannot sign in, so the secret token in the address takes its place
    requires_auth = False
    _last_error = ""

    @staticmethod
    def path(token: str) -> str:
        """Return the path that wakes the feeder the token belongs to."""
        return f"{_PATH}/{token}"

    async def get(self, request: web.Request, token: str) -> web.Response:
        """Start the live view.

        Args:
            request: The request.
            token: The token of the feeder to wake.

        Returns:
            The go2rtc source to play, or an error that makes go2rtc give up.
        """
        hass = request.app[KEY_HASS]
        camera = hass.data[DATA_WAKE].get(token)
        if camera is None or not _is_local(hass, request):
            return web.Response(status=HTTPStatus.NOT_FOUND)
        try:
            source = await camera.async_wake()
        except HomeAssistantError as err:
            # go2rtc keeps asking while a viewer waits, so report each reason once
            level = logging.DEBUG if str(err) == self._last_error else logging.WARNING
            self._last_error = str(err)
            LOGGER.log(level, "The live view did not open for go2rtc: %s", err)
            return web.Response(status=HTTPStatus.SERVICE_UNAVAILABLE, text=str(err))
        self._last_error = ""
        return web.Response(text=source)


class LivePictureView(HomeAssistantView):
    """Shows a feeder's latest visitor without waking it, for this machine only.

    Scrypted asks for a still picture whenever the Home app shows the camera. The stream
    would wake the feeder each time, so this gives it a picture from elsewhere. The name
    is the one that already opens the live stream, so it needs no further secret.
    """

    url = f"{_PICTURE_PATH}/{{name}}"
    name = "api:birdbuddy:picture"
    requires_auth = False

    async def get(self, request: web.Request, name: str) -> web.Response:
        """Return the picture.

        Args:
            request: The request.
            name: The name of the feeder's stream in the go2rtc add-on.

        Returns:
            The picture, or an empty answer if there is no such feeder.
        """
        hass = request.app[KEY_HASS]
        if _is_local(hass, request):
            for camera in hass.data[DATA_WAKE].values():
                if stream_name(camera.feeder.id) == name:
                    picture = await camera.async_camera_image()
                    return web.Response(body=picture, content_type=camera.content_type)
        return web.Response(status=HTTPStatus.NOT_FOUND)
