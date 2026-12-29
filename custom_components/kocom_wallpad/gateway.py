"""Gateway for Kocom Wallpad."""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field
from typing import Optional, Dict, Tuple, List, Callable

from homeassistant.core import HomeAssistant, Event, callback
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers import entity_registry as er, restore_state
from homeassistant.const import Platform
from homeassistant.helpers.dispatcher import async_dispatcher_send

from .const import (
    LOGGER,
    DOMAIN,
    RECV_POLL_SEC,
    IDLE_GAP_SEC,
    SEND_RETRY_MAX,
    SEND_RETRY_GAP,
    DeviceType,
    SubType,
    ELEVATOR_CALL_TIMEOUT_SEC,
)
from .models import DeviceKey, DeviceState
from .transport import AsyncConnection
from .controller import KocomController


@dataclass(slots=True)
class _CmdItem:
    key: DeviceKey
    action: str
    kwargs: dict
    future: asyncio.Future = field(default_factory=lambda: asyncio.get_running_loop().create_future())


class _PendingWaiter:

    __slots__ = ("key", "predicate", "future")

    def __init__(
        self, 
        key: DeviceKey,
        predicate: Callable[[DeviceState], bool],
        loop: asyncio.AbstractEventLoop
    ) -> None:
        self.key = key
        self.predicate = predicate
        self.future: asyncio.Future[DeviceState] = loop.create_future()


class EntityRegistry:
    """In-memory entity registry (for gateway internal use)."""

    def __init__(self) -> None:
        """Initialize the registry."""
        self._states: Dict[Tuple[int, int, int, int], DeviceState] = {}
        self._shadow: Dict[Tuple[int, int, int, int], DeviceState] = {}
        self.by_platform: Dict[Platform, Dict[str, DeviceState]] = {}

    def upsert(self, dev: DeviceState, allow_insert: bool = True) -> tuple[bool, bool]:
        k = dev.key.key
        old = self._states.get(k)
        is_new = old is None

        if is_new and not allow_insert:
            return False, False
        if is_new:
            self._states[k] = dev
            self.by_platform.setdefault(dev.platform, {})[dev.key.unique_id] = dev
            return True, True

        platform_changed = (old.platform != dev.platform)
        state_changed = (old.state != dev.state)
        attr_changed = (old.attribute != dev.attribute)
        changed = platform_changed or state_changed or attr_changed

        if changed:
            if platform_changed:
                self.by_platform.get(old.platform, {}).pop(old.key.unique_id, None)
            self.by_platform.setdefault(dev.platform, {})[dev.key.unique_id] = dev
            self._states[k] = dev
        return False, changed

    def get(self, key: DeviceKey, include_shadow: bool = False) -> Optional[DeviceState]:
        dev = self._states.get(key.key)
        if dev is None and include_shadow:
            return self._shadow.get(key.key)
        return dev

    def promote(self, key: DeviceKey) -> bool:
        """shadow -> real promotion (becomes a target for entity creation)"""
        k = key.key
        dev = self._shadow.pop(k, None)
        if dev is None:
            return False
        self._states[k] = dev
        self.by_platform.setdefault(dev.platform, {})[dev.key.unique_id] = dev
        return True

    def all_by_platform(self, platform: Platform) -> List[DeviceState]:
        return list(self.by_platform.get(platform, {}).values())


class KocomGateway:
    """Connection/Receive Loop/Transmission Queue/Entity Registry Management Hub."""

    def __init__(
        self, 
        hass: HomeAssistant, 
        entry: ConfigEntry,
        host: str,
        port: int | None
    ) -> None:
        """Initialize the gateway."""
        self.hass = hass
        self.entry = entry
        self.host = host
        self.device_id: str | None = None
        self.port = port
        self.conn = AsyncConnection(host=host, port=port)
        self.controller = KocomController(self)
        self.registry = EntityRegistry()
        self._tx_queue: asyncio.Queue[_CmdItem] = asyncio.Queue()
        self._task_reader: asyncio.Task | None = None
        self._task_sender: asyncio.Task | None = None
        self._task_poller: asyncio.Task | None = None
        self._poll_interval: float = 60.0  # 1분 주기
        self._scanning_interval: float = 0.8
        self._pendings: list[_PendingWaiter] = []
        self._last_rx_monotonic: float = 0.0
        self._last_tx_monotonic: float = 0.0
        self._restore_mode: bool = False
        self._force_register_uid: str | None = None
        self._known_device_uids: set[str] = set()
        self._known_poll_targets: set[tuple[DeviceType, int]] = set()
        self._elevator_call_timers: dict[tuple[int, int], asyncio.TimerHandle] = {}

    async def async_start(self) -> None:
        LOGGER.info("Starting gateway - %s:%s", self.host, self.port or "")
        await self.conn.open()
        self._last_rx_monotonic = self.conn.idle_since()
        self._last_tx_monotonic = self.conn.idle_since()
        self._task_reader = asyncio.create_task(self._read_loop())
        self._task_sender = asyncio.create_task(self._sender_loop())
        self._task_poller = asyncio.create_task(self._poll_loop())

    async def async_stop(self, event: Event | None = None) -> None:
        LOGGER.info("Stopping gateway - %s:%s", self.host, self.port or "")
        
        # 1. 실행 중인 태스크 취소 목록 구성
        tasks = [t for t in (self._task_poller, self._task_sender, self._task_reader) if t]
        for timer in self._elevator_call_timers.values():
            timer.cancel()
        self._elevator_call_timers.clear()
        for t in tasks:
            t.cancel()

        # 2. 소켓 스트림 종료
        await self.conn.close()

        # 3. 모든 태스크가 안전하게 빠져나올 때까지 대기 (Task was destroyed 경고 방지)
        for t in tasks:
            with contextlib.suppress(asyncio.CancelledError):
                await t

    def is_idle(self) -> bool:
        return self.conn.idle_since() >= IDLE_GAP_SEC

    async def _read_loop(self) -> None:
        try:
            LOGGER.debug("Starting read loop")
            while True:
                if not self.conn._is_connected():
                    await asyncio.sleep(2)
                    continue
                chunk = await self.conn.recv(512, RECV_POLL_SEC)
                if chunk:
                    self._last_rx_monotonic = asyncio.get_running_loop().time()
                    self.controller.feed(chunk)
        except asyncio.CancelledError:
            LOGGER.debug("Read loop cancelled")
            return
        except Exception as e:
            LOGGER.exception("Unexpected error in read loop: %s", e)

    async def async_send_action(self, key: DeviceKey, action: str, **kwargs) -> bool:
        item = _CmdItem(key=key, action=action, kwargs=kwargs)
        await self._tx_queue.put(item)
        try:
            res = await item.future   # 워커가 set_result(True/False)
            return bool(res)
        except asyncio.CancelledError:
            if not item.future.done():
                item.future.set_result(False)
            raise

    def on_device_state(self, dev: DeviceState) -> None:  
        allow_insert = True
        if dev.key.device_type in (DeviceType.LIGHT, DeviceType.OUTLET):
            allow_insert = bool(getattr(dev, "_is_register", True))
            # An existing HA entity must also be restored when its first
            # live report says that the device is off.
            if dev.key.unique_id in self._known_device_uids:
                allow_insert = True
            if getattr(self, "_force_register_uid", None) == dev.key.unique_id:
                allow_insert = True

        is_new, changed = self.registry.upsert(dev, allow_insert=allow_insert)
        if is_new:
            LOGGER.info("New device has been detected. Register -> %s", dev.key)
            async_dispatcher_send(
                self.hass,
                self.async_signal_new_device(dev.platform),
                [dev],
            )
            self._notify_pendings(dev)
            self._update_elevator_call_timer(dev)
            return

        if changed:
            LOGGER.debug("Device state has been changed. Update -> %s", dev.key)
            async_dispatcher_send(
                self.hass,
                self.async_signal_device_updated(dev.key.unique_id),
                dev,
            )
        self._notify_pendings(dev)
        self._update_elevator_call_timer(dev)

    def _update_elevator_call_timer(self, dev: DeviceState) -> None:
        """Start or clear the fallback timer for an elevator call."""
        if dev.key.device_type != DeviceType.ELEVATOR or dev.key.sub_type != SubType.DIRECTION:
            return

        timer_key = (dev.key.room_index, dev.key.device_index)
        previous = self._elevator_call_timers.pop(timer_key, None)
        if previous is not None:
            previous.cancel()

        if dev.state != "called":
            return

        loop = asyncio.get_running_loop()
        self._elevator_call_timers[timer_key] = loop.call_later(
            ELEVATOR_CALL_TIMEOUT_SEC,
            self._expire_elevator_call,
            timer_key,
        )

    def _expire_elevator_call(self, timer_key: tuple[int, int]) -> None:
        """Reset stale elevator call state when no arrival packet was received."""
        self._elevator_call_timers.pop(timer_key, None)
        room_index, device_index = timer_key
        direction_key = DeviceKey(DeviceType.ELEVATOR, room_index, device_index, SubType.DIRECTION)
        direction = self.registry.get(direction_key)
        if direction is None or direction.state != "called":
            return

        LOGGER.info("Elevator call timed out; resetting state. room=%s", room_index)
        switch_key = DeviceKey(DeviceType.ELEVATOR, room_index, device_index, SubType.NONE)
        packet = getattr(direction, "_packet", bytes())
        switch_state = DeviceState(switch_key, Platform.SWITCH, {}, False)
        direction_state = DeviceState(direction_key, Platform.SENSOR, {}, "idle")
        switch_state._packet = packet
        direction_state._packet = packet
        self.on_device_state(switch_state)
        self.on_device_state(direction_state)

    @callback
    def async_signal_new_device(self, platform: Platform) -> str:
        return f"{DOMAIN}_new_{platform.value}_{self.host}"

    @callback
    def async_signal_device_updated(self, unique_id: str) -> str:
        return f"{DOMAIN}_updated_{unique_id}"

    def get_devices_from_platform(self, platform: Platform) -> list[DeviceState]:
        return self.registry.all_by_platform(platform)

    async def _async_put_entity_dispatch_packet(self, entity_id: str) -> None:
        restore_data = restore_state.async_get(self.hass)
        last_states = getattr(restore_data, "last_states_by_entity_id", None)

        if last_states is None:
            last_states = getattr(restore_data, "last_states", {})

        state = last_states.get(entity_id)
        if not (state and state.extra_data):
            return
        packet = state.extra_data.as_dict().get("packet")
        if not packet:
            return
        ent_reg = er.async_get(self.hass)
        ent_entry = ent_reg.async_get(entity_id)
        if ent_entry and ent_entry.unique_id:
            self._force_register_uid = ent_entry.unique_id.split(":")[0]
        LOGGER.debug("Restore state -> packet: %s", packet)
        self.controller._dispatch_packet(bytes.fromhex(packet))
        self._force_register_uid = None
        device_storage = state.extra_data.as_dict().get("device_storage", {})
        LOGGER.debug("Restore state -> device_storage: %s", device_storage)
        self.controller._device_storage = device_storage

    async def async_get_entity_registry(self) -> None:
        self._restore_mode = True
        try:
            entity_registry = er.async_get(self.hass)
            entities = er.async_entries_for_config_entry(entity_registry, self.entry.entry_id)
            for entity in entities:
                key = None
                # Entity unique IDs are generated as <device key>:<host>.
                # Keep the keys even if HA has no extra restore data yet.
                uid, separator, host = entity.unique_id.partition(":")
                if separator and host == str(self.host):
                    try:
                        device_type, room_and_index, sub_type = uid.split("-")
                        room, index = room_and_index.split("_")
                        dtype = DeviceType(int(device_type))
                        key = DeviceKey(dtype, int(room), int(index), SubType(int(sub_type)))
                    except (ValueError, TypeError):
                        pass
                    else:
                        self._known_device_uids.add(key.unique_id)
                        if dtype not in (DeviceType.ELEVATOR, DeviceType.UNKNOWN):
                            self._known_poll_targets.add((dtype, key.room_index))
                await self._async_put_entity_dispatch_packet(entity.entity_id)
                if key is not None and key.device_type == DeviceType.ELEVATOR:
                    self._restore_missing_elevator_entity(key, entity.entity_id)
        finally:
            self._restore_mode = False

    def _restore_missing_elevator_entity(self, key: DeviceKey, entity_id: str) -> None:
        """Register an existing elevator entity when no packet can be replayed."""
        defaults = {
            SubType.NONE: (Platform.SWITCH, False),
            SubType.DIRECTION: (Platform.SENSOR, "idle"),
            SubType.FLOOR: (Platform.SENSOR, "unknown"),
        }
        if key.sub_type not in defaults or self.registry.get(key) is not None:
            return
        platform, state = defaults[key.sub_type]
        if not entity_id.startswith(f"{platform.value}."):
            return
        LOGGER.debug("Restoring elevator entity from registry: %s", entity_id)
        self.on_device_state(DeviceState(key, platform, {}, state))

    def _notify_pendings(self, dev: DeviceState) -> None:
        if not self._pendings:
            return
        hit: list[_PendingWaiter] = []
        for p in self._pendings:
            try:
                if p.key.key == dev.key.key and p.predicate(dev):
                    hit.append(p)
            except Exception:
                continue
        if hit:
            for p in hit:
                if not p.future.done():
                    p.future.set_result(dev)
                try:
                    self._pendings.remove(p)
                except ValueError:
                    pass

    async def _wait_for_confirmation(
        self,
        key: DeviceKey,
        predicate: Callable[[DeviceState], bool],
        timeout: float,
    ) -> DeviceState:
        loop = asyncio.get_running_loop()
        waiter = _PendingWaiter(key, predicate, loop)
        self._pendings.append(waiter)
        try:
            return await asyncio.wait_for(waiter.future, timeout=timeout)
        finally:
            if waiter in self._pendings:
                try:
                    self._pendings.remove(waiter)
                except ValueError:
                    pass

    async def _sender_loop(self) -> None:
        LOGGER.debug("Starting sender loop")
        try:
            while True:
                item = await self._tx_queue.get()
                if item is None:
                    continue

                try:
                    packet, expect_predicate, timeout = self.controller.generate_command(
                        item.key, item.action, **item.kwargs
                    )
                except Exception as e:
                    LOGGER.exception("generate_command failed: %s", e)
                    if not item.future.done():
                        item.future.set_result(False)
                    self._tx_queue.task_done()
                    continue

                success = False
                for attempt in range(1, SEND_RETRY_MAX + 1):
                    LOGGER.debug("TX idle wait (max 1.0s) before '%s'...", item.action)
                    t0 = asyncio.get_running_loop().time()
                    while not self.is_idle():
                        await asyncio.sleep(0.01)
                        if asyncio.get_running_loop().time() - t0 > 1.0:
                            LOGGER.debug("Idle wait timeout (%.2fs).", asyncio.get_running_loop().time() - t0)
                            break

                    if not self.conn._is_connected():
                        LOGGER.warning("Connection not ready. '%s' abort.", item.action)
                        break

                    try:
                        await self.conn.send(packet)
                    except Exception as e:
                        LOGGER.warning("Send failed on attempt %d: %s", attempt, e)
                        if attempt < SEND_RETRY_MAX:
                            await asyncio.sleep(SEND_RETRY_GAP)
                            continue
                        else:
                            break

                    self._last_tx_monotonic = asyncio.get_running_loop().time()

                    try:
                        _ = await self._wait_for_confirmation(item.key, expect_predicate, timeout)
                        LOGGER.debug("Command '%s' confirmed (attempt %d).", item.action, attempt)
                        success = True
                        break
                    except asyncio.TimeoutError:
                        if attempt < SEND_RETRY_MAX:
                            LOGGER.warning(
                                "No confirmation for '%s' (attempt %d/%d). Retrying in %.2fs...",
                                item.action, attempt, SEND_RETRY_MAX, SEND_RETRY_GAP
                            )
                            await asyncio.sleep(SEND_RETRY_GAP)
                        else:
                            LOGGER.error("Command '%s' failed after %d attempts.", item.action, SEND_RETRY_MAX)

                if not item.future.done():
                    item.future.set_result(success)

                self._tx_queue.task_done()
        except asyncio.CancelledError:
            LOGGER.debug("Sender loop cancelled")
            return
        except Exception as e:
            LOGGER.exception("Unexpected error in sender loop: %s", e)

    async def _poll_loop(self) -> None:
        LOGGER.info("Starting background polling loop (interval: %.1fs)", self._poll_interval)
        try:
            # 부팅 직후 엔티티 등록 및 통신 안정화 대기
            await asyncio.sleep(10)

            while True:
                if not self.conn._is_connected():
                    await asyncio.sleep(2)
                    continue

                # 등록된 기기 목록에서 (기기 종류, 방 번호) 세트 추출
                target_devices: set[tuple[DeviceType, int]] = set(self._known_poll_targets)
                try:
                    for dev in list(self.registry._states.values()):
                        if dev and hasattr(dev, "key") and dev.key.device_type not in (DeviceType.ELEVATOR, DeviceType.UNKNOWN):
                            target_devices.add((dev.key.device_type, dev.key.room_index))
                except Exception as e:
                    LOGGER.warning("Error collecting polling targets: %s", e)

                # 레지스트리가 비어있을 때를 대비한 기본 기기 등록
                if not target_devices:
                    target_devices = {
                        (DeviceType.VENTILATION, 0),
                        (DeviceType.THERMOSTAT, 0),
                        (DeviceType.LIGHT, 0),
                        (DeviceType.OUTLET, 0),
                    }

                for dev_type, room_index in target_devices:
                    if not self.conn._is_connected():
                        break

                    while not self._tx_queue.empty():
                        await asyncio.sleep(0.5)

                    while not self.is_idle():
                        await asyncio.sleep(0.05)

                    try:
                        packet = self.controller.generate_poll_command(dev_type, room_index)
                        await self.conn.send(packet)
                        self._last_tx_monotonic = asyncio.get_running_loop().time()
                        LOGGER.debug("Polling packet sent: %s (room %d)", dev_type.name, room_index)
                    except Exception as e:
                        LOGGER.warning("Failed to send polling packet for %s (room %d): %s", dev_type.name, room_index, e)

                    await asyncio.sleep(self._scanning_interval)

                await asyncio.sleep(self._poll_interval)

        except asyncio.CancelledError:
            LOGGER.debug("Polling loop cancelled")
            return
        except Exception as e:
            LOGGER.exception("Unexpected error in poll loop: %s", e)
