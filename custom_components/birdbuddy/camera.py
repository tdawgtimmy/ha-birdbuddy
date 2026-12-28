"""The Bird Buddy live view camera."""

from __future__ import annotations

import asyncio
import contextlib
from functools import partial
import json
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

from homeassistant.components.camera import Camera, CameraEntityFeature
from homeassistant.components.camera.webrtc import (
    DATA_WEBRTC_PROVIDERS,
    CameraWebRTCProvider,
    WebRTCError,
    WebRTCMessage,
    WebRTCSendMessage,
)
from homeassistant.components.image import Image, async_get_image
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP
from homeassistant.core import HomeAssistant, callback
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .const import DOMAIN, LOGGER
from .coordinator import BirdBuddyDataUpdateCoordinator
from .device import BirdBuddyDevice
from .entity import BirdBuddyMixin
from .live_relay import SignalingRelay
from .live_view import MAX_FAILURES, LiveView, LiveViewError
from .live_wake import (
    DATA_WAKE,
    async_check_stream,
    async_clear_stream_issue,
    async_count_viewers,
    async_wake_token,
    stream_name,
)

# Stop a live view after this long. It uses battery, and the feeder cannot detect
# birds while it is streaming.
MAX_VIEW_SECONDS = 300
# After that limit, refuse new views this long, because dashboards reconnect alone.
REST_SECONDS = 30
# Keep the view ready this long after the viewer left, so a quick reopen is instant.
IDLE_SECONDS = 20
KEEP_SECONDS = 10
# Bird Buddy signs the video address for 299 seconds. Do not reuse it near the end.
REUSE_SECONDS = 240
# How often to ask the go2rtc add-on for viewers, and how many times in a row it must
# report none. Connecting takes a few seconds, during which there is no viewer yet.
VIEWER_CHECK_SECONDS = 5
VIEWER_CHECKS = 3
# Stands for everybody who watches through the go2rtc add-on
_ADDON = "go2rtc add-on"

_LIMIT_MESSAGE = (
    "The live view stopped to save the feeder's battery. Open it again in a moment."
)
_PLACEHOLDER = (
    b'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 1680 1080">'
    b'<rect width="1680" height="1080" fill="#37474f"/>'
    b'<text x="840" y="560" fill="#eceff1" font-family="sans-serif" font-size="64" '
    b'text-anchor="middle">Open to start the live view</text></svg>'
)


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up the Bird Buddy live view cameras from a config entry.

    Args:
        hass: The Home Assistant instance.
        entry: The config entry being set up.
        async_add_entities: Callback used to register the new entities.
    """
    coordinator: BirdBuddyDataUpdateCoordinator = hass.data[DOMAIN][entry.entry_id]
    async_add_entities(
        BirdBuddyLiveCamera(hass, feeder, coordinator)
        for feeder in coordinator.feeders.values()
    )


def go2rtc_source(config: dict[str, Any], address: str) -> str:
    """Describe the feeder's video to go2rtc.

    Args:
        config: The WebRTC details of the running live view.
        address: The local signaling address go2rtc should connect to.

    Returns:
        The go2rtc source.
    """
    query = parse_qs(urlsplit(config["wssUrl"]).query)
    client_id = query.get("X-Amz-ClientId", [""])[0]
    servers = [
        {
            key: server[key]
            for key in ("urls", "username", "credential")
            if server.get(key)
        }
        for server in config.get("iceServers") or []
    ]
    return (
        f"webrtc:{address}#format=kinesis#client_id={client_id}"
        f"#ice_servers={json.dumps(servers, separators=(',', ':'))}"
    )


class BirdBuddyLiveCamera(BirdBuddyMixin, Camera):
    """Starts the feeder's live view only while somebody is watching.

    Overriding async_handle_async_webrtc_offer makes Home Assistant offer WebRTC only,
    and keeps it from asking for a stream address at startup.
    """

    _attr_has_entity_name = True
    _attr_name = "Live"
    _attr_supported_features = CameraEntityFeature.STREAM

    def __init__(
        self,
        hass: HomeAssistant,
        feeder: BirdBuddyDevice,
        coordinator: BirdBuddyDataUpdateCoordinator,
    ) -> None:
        """Initialize the camera without contacting the feeder.

        Args:
            hass: The Home Assistant instance.
            feeder: The Bird Buddy device this entity represents.
            coordinator: The coordinator providing feeder updates.
        """
        Camera.__init__(self)
        BirdBuddyMixin.__init__(self, feeder, coordinator)
        self._attr_unique_id = f"{self.feeder.id}-live"
        self._live = LiveView(coordinator.client, self.feeder.id)
        self._relay = SignalingRelay(async_get_clientsession(hass))
        self._lock = asyncio.Lock()
        self._source: str | None = None
        self._started = 0.0
        self._rest_until = 0.0
        self._viewer: str | None = None
        self._send: WebRTCSendMessage | None = None
        self._offered = False
        self._early: list[Any] = []
        self._watch_task: asyncio.Task | None = None
        self._idle_task: asyncio.Task | None = None
        self._addon_task: asyncio.Task | None = None
        self._addon_hold = False
        self._picture: Image | None = None
        self._token = ""

    def _go2rtc(self) -> CameraWebRTCProvider | None:
        """Find Home Assistant's go2rtc, which connects viewers to the feeder."""
        for provider in self.hass.data.get(DATA_WEBRTC_PROVIDERS) or ():
            if provider.domain == "go2rtc":
                return provider
        return None

    async def async_added_to_hass(self) -> None:
        """Accept calls from the go2rtc add-on, and stop with Home Assistant."""
        await super().async_added_to_hass()
        self._token = async_wake_token(
            self.hass, self.coordinator.config_entry, self.feeder.id
        )
        self.hass.data[DATA_WAKE][self._token] = self
        self._check_addon()
        self.async_on_remove(self.coordinator.async_add_listener(self._check_addon))

        async def _stopping(_event: Any) -> None:
            await self._shut_down()

        self.async_on_remove(
            self.hass.bus.async_listen(EVENT_HOMEASSISTANT_STOP, _stopping)
        )

    async def async_will_remove_from_hass(self) -> None:
        """Stop the live view when the camera is removed."""
        self.hass.data[DATA_WAKE].pop(self._token, None)
        async_clear_stream_issue(self.hass, self.feeder.id)
        await self._shut_down()
        await super().async_will_remove_from_hass()

    @callback
    def _check_addon(self) -> None:
        """Check that the go2rtc add-on has this feeder's stream."""
        self.hass.async_create_background_task(
            async_check_stream(
                self.hass, self.feeder.id, self.feeder.name, self._token
            ),
            "birdbuddy go2rtc add-on check",
        )

    async def _shut_down(self) -> None:
        if self._viewer:
            self.close_webrtc_session(self._viewer)
        self._cancel_idle()
        if self._addon_task:
            self._addon_task.cancel()
        async with self._lock:
            await self._end_live()

    async def stream_source(self) -> str | None:
        """Return the address of the open live view. Never starts one."""
        return self._source

    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Show the latest visitor, without waking the feeder.

        Bird Buddy's picture addresses expire, so the last picture is kept.
        """
        entity_id = er.async_get(self.hass).async_get_entity_id(
            "image", DOMAIN, f"{self.feeder.id}-recent-image"
        )
        if entity_id:
            # This fails while there is no visitor yet, or once the address expired
            with contextlib.suppress(HomeAssistantError):
                self._picture = await async_get_image(self.hass, entity_id, timeout=8)
        if self._picture:
            self.content_type = self._picture.content_type
            return self._picture.content
        self.content_type = "image/svg+xml"
        return _PLACEHOLDER

    async def async_wake(self) -> str:
        """Start the live view for the go2rtc add-on.

        go2rtc calls again and again while a viewer stays connected to a stream that
        ended. After the time limit, the feeder therefore rests until they have left.

        Returns:
            The go2rtc source of the live view.

        Raises:
            HomeAssistantError: If the live view cannot start now.
        """
        if self._viewer not in (None, _ADDON):
            msg = "The live view is already open on another screen."
            raise HomeAssistantError(msg)
        viewers = await async_count_viewers(self.hass, stream_name(self.feeder.id))
        if viewers is None:
            msg = "The go2rtc add-on does not say who is watching."
            raise HomeAssistantError(msg)
        if time.monotonic() < self._rest_until or (self._addon_hold and viewers):
            raise HomeAssistantError(_LIMIT_MESSAGE)
        if self._viewer not in (None, _ADDON):
            msg = "The live view is already open on another screen."
            raise HomeAssistantError(msg)

        self._addon_hold = False
        self._viewer = _ADDON
        self._cancel_idle()
        try:
            async with self._lock:
                await self._ensure_live()
                source = self._source
        except LiveViewError as err:
            self._release(_ADDON)
            raise HomeAssistantError(str(err)) from err
        except BaseException:
            self._release(_ADDON)
            raise
        if source is None or self._viewer != _ADDON:
            msg = "The live view ended while it was starting."
            raise HomeAssistantError(msg)
        if self._addon_task is None or self._addon_task.done():
            self._addon_task = self.hass.async_create_background_task(
                self._watch_addon(), "birdbuddy go2rtc add-on viewers"
            )
        return source

    async def _watch_addon(self) -> None:
        """Let go of the go2rtc add-on once it has no viewers left."""
        empty = 0
        while self._viewer == _ADDON:
            await asyncio.sleep(VIEWER_CHECK_SECONDS)
            viewers = await async_count_viewers(self.hass, stream_name(self.feeder.id))
            empty = empty + 1 if viewers == 0 else 0
            if empty >= VIEWER_CHECKS:
                self._release(_ADDON)

    async def async_handle_async_webrtc_offer(
        self, offer_sdp: str, session_id: str, send_message: WebRTCSendMessage
    ) -> None:
        """Start the live view, then let go2rtc connect the viewer to it."""
        if time.monotonic() < self._rest_until:
            raise HomeAssistantError(_LIMIT_MESSAGE)
        if self._viewer:
            msg = "The live view is already open on another screen."
            raise HomeAssistantError(msg)
        if (provider := self._go2rtc()) is None:
            msg = "go2rtc is not running in Home Assistant."
            raise HomeAssistantError(msg)

        self._viewer, self._send = session_id, send_message
        self._offered, self._early = False, []
        self._cancel_idle()
        try:
            async with self._lock:
                if self._viewer != session_id:
                    return
                await self._ensure_live()
            if self._viewer != session_id:
                return
            await provider.async_handle_async_webrtc_offer(
                self,
                offer_sdp,
                session_id,
                partial(self._forward, session_id, send_message),
            )
            while self._viewer == session_id and self._early:
                await provider.async_on_webrtc_candidate(session_id, self._early.pop(0))
            self._offered = True
        except LiveViewError as err:
            self._release(session_id)
            raise HomeAssistantError(str(err)) from err
        except BaseException:
            provider.async_close_session(session_id)
            self._release(session_id)
            raise
        finally:
            if self._viewer is None:
                self._schedule_idle()

    @callback
    def _forward(
        self, session_id: str, send_message: WebRTCSendMessage, message: WebRTCMessage
    ) -> None:
        """Pass go2rtc's messages on, and let go of the viewer after an error."""
        send_message(message)
        if isinstance(message, WebRTCError):
            self.close_webrtc_session(session_id)

    async def async_on_webrtc_candidate(self, session_id: str, candidate: Any) -> None:
        """Pass on a viewer's network address, once go2rtc knows the viewer."""
        if session_id != self._viewer:
            return
        if not self._offered:
            self._early.append(candidate)
        elif provider := self._go2rtc():
            await provider.async_on_webrtc_candidate(session_id, candidate)

    @callback
    def close_webrtc_session(self, session_id: str) -> None:
        """Let go of a viewer."""
        if provider := self._go2rtc():
            provider.async_close_session(session_id)
        self._release(session_id)

    @callback
    def _release(self, session_id: str) -> None:
        if self._viewer == session_id:
            self._viewer = self._send = None
            self._schedule_idle()

    @callback
    def _cancel_idle(self) -> None:
        if self._idle_task:
            self._idle_task.cancel()
            self._idle_task = None

    @callback
    def _schedule_idle(self) -> None:
        self._cancel_idle()
        self._idle_task = self.hass.async_create_background_task(
            self._stop_when_idle(), "birdbuddy live view idle"
        )

    async def _stop_when_idle(self) -> None:
        await asyncio.sleep(IDLE_SECONDS)
        # From here on a new viewer waits for the lock instead of cancelling the stop
        self._idle_task = None
        async with self._lock:
            if self._viewer is None:
                await self._end_live()

    async def _ensure_live(self) -> None:
        """Start or reuse a live view. Call with the lock held."""
        if self._source and time.monotonic() - self._started < REUSE_SECONDS:
            return
        await self._end_live()
        config = await self._live.start()
        try:
            address = await self._relay.start(config["wssUrl"])
        except BaseException:
            await self._live.stop()
            raise
        self._source = go2rtc_source(config, address)
        self._started = time.monotonic()
        self._watch_task = self.hass.async_create_background_task(
            self._watch(), "birdbuddy live view watch"
        )
        self._attr_is_streaming = True
        self.async_write_ha_state()

    async def _end_live(self) -> None:
        """Stop the live view, if there is one. Call with the lock held."""
        if self._source is None:
            return
        self._source = None
        task, self._watch_task = self._watch_task, None
        if task and task is not asyncio.current_task():
            task.cancel()
        await self._relay.stop()
        await self._live.stop()
        self._attr_is_streaming = False
        self.async_write_ha_state()

    async def _watch(self) -> None:
        """Keep the live view going until the time limit or the feeder ends it."""
        failures = 0
        message = "The feeder ended the live view."
        while True:
            await asyncio.sleep(KEEP_SECONDS)
            if time.monotonic() - self._started >= MAX_VIEW_SECONDS:
                message = _LIMIT_MESSAGE
                break
            try:
                if not await self._live.keep():
                    break
                failures = 0
            except Exception as err:  # noqa: BLE001
                failures += 1
                LOGGER.debug("Keeping the view failed with %s", type(err).__name__)
                if failures > MAX_FAILURES:
                    break
        self._rest_until = time.monotonic() + REST_SECONDS
        if self._viewer:
            viewer, send = self._viewer, self._send
            self._addon_hold = viewer == _ADDON
            self.close_webrtc_session(viewer)
            if send:
                send(WebRTCError("birdbuddy_live_view_ended", message))
        self._cancel_idle()
        async with self._lock:
            await self._end_live()
