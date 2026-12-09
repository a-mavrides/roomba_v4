from __future__ import annotations

from homeassistant.components.sensor import SensorDeviceClass, SensorEntity, SensorStateClass
from homeassistant.helpers.entity import EntityCategory
from homeassistant.helpers.icon import icon_for_battery_level
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import RoombaV4ConfigEntry
from .const import DOMAIN
from .entity import RoombaV4Entity
from .freshness import telemetry_freshness
from .localization import state_key


def _status_is_charging(status: dict | None) -> bool:
    status = status or {}
    vacuum_state = str(status.get("vacuum_state") or "").lower()
    mission_phase = str(status.get("mission_phase") or "").lower()
    # Current mission activity overrides a dock-contact value retained in a delta.
    if vacuum_state in {"cleaning", "paused", "returning", "idle"}:
        return False
    return bool(
        status.get("dock_contact") is True
        or vacuum_state in {"charging"}
        or mission_phase in {"charge", "chargecompleted", "recharge"}
    )

async def async_setup_entry(hass: HomeAssistant, entry: RoombaV4ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    coordinator = hass.data[DOMAIN][entry.entry_id]
    async_add_entities([
        FirmwareSensor(coordinator),
        SkuSensor(coordinator),
        ActiveMapIdSensor(coordinator),
        ActiveMapVersionSensor(coordinator),
        MapUrlKnownSensor(coordinator),
        RoomsCountSensor(coordinator),
        RoutinesCountSensor(coordinator),
        AvailableRoutinesSensor(coordinator),
        StatusMessageSensor(coordinator),
        BatterySensor(coordinator),
        MissionPhaseSensor(coordinator),
        MissionCycleSensor(coordinator),
        MissionErrorSensor(coordinator),
        LastEventSensor(coordinator),
        CleaningModeSensor(coordinator),
        OperatingModeSensor(coordinator),
        PositionXSensor(coordinator),
        PositionYSensor(coordinator),
        PositionThetaSensor(coordinator),
    ])

class _BaseSensor(RoombaV4Entity, SensorEntity):
    def __init__(self, coordinator, suffix: str) -> None:
        RoombaV4Entity.__init__(self, coordinator, suffix)



_TRANSLATED_STATES = {
    "cleaning_mode": [
        "vacuum",
        "mop",
        "vacuum_mop"
    ],
    "mission_phase": [
        "run",
        "resume",
        "new",
        "explore",
        "pause",
        "paused",
        "stop",
        "idle",
        "ready",
        "charge",
        "chargecompleted",
        "recharge",
        "evac",
        "dock",
        "dockend",
        "padwash",
        "paddry",
        "none",
        "startup_shadow_refresh",
        "hmmidmssn",
        "return",
        "returning",
        "homing",
        "dockroute",
        "dockroutecomplete",
        "hmusr",
        "hmusrdock"
    ],
    "mission_cycle": [
        "none",
        "idle",
        "clean",
        "quick",
        "spot",
        "train",
        "mapping",
        "evac"
    ],
    "last_event": [
        "cleaning_started",
        "cleaning_finished",
        "mission_error",
        "docked"
    ],
    "status_message": [
        "roomba_is_cleaning",
        "roomba_is_paused",
        "roomba_is_returning_to_the_dock",
        "roomba_is_idle",
        "roomba_is_docked_but_the_bin_is_missing",
        "roomba_is_ready_to_vacuum_and_mop",
        "roomba_is_ready_to_vacuum_but_not_mop",
        "roomba_is_docked_and_charging",
        "roomba_status_is_updating",
        "roomba_needs_attention",
        "roomba_is_not_ready"
    ],
    "available_routines": [
        "clean_dirty_rooms",
        "clean_all_rooms",
        "spot_clean",
        "clean_dirty_rooms_clean_all_rooms",
        "clean_dirty_rooms_spot_clean",
        "clean_all_rooms_clean_dirty_rooms",
        "clean_all_rooms_spot_clean",
        "spot_clean_clean_dirty_rooms",
        "spot_clean_clean_all_rooms",
        "clean_dirty_rooms_clean_all_rooms_spot_clean",
        "clean_dirty_rooms_spot_clean_clean_all_rooms",
        "clean_all_rooms_clean_dirty_rooms_spot_clean",
        "clean_all_rooms_spot_clean_clean_dirty_rooms",
        "spot_clean_clean_dirty_rooms_clean_all_rooms",
        "spot_clean_clean_all_rooms_clean_dirty_rooms"
    ],
    "map_url_known": [
        "true",
        "false"
    ],
    "operating_mode": [
        "0",
        "1",
        "2",
        "3",
        "4",
        "5",
        "6",
        "7",
        "8",
        "9",
        "10"
    ],
    "mission_error": [
        "0"
    ]
}


class _TranslatedStateSensor(_BaseSensor):
    """Expose display translations while retaining raw state values."""

    _attr_device_class = SensorDeviceClass.ENUM

    @property
    def native_value(self):
        value = self._raw_value()
        if value is None:
            return None
        key = state_key(str(value))
        return key if key in _TRANSLATED_STATES[self._attr_translation_key] else str(value)

    @property
    def options(self) -> list[str]:
        options = list(_TRANSLATED_STATES[self._attr_translation_key])
        value = self.native_value
        if value is not None and str(value) not in options:
            options.append(str(value))
        return options


class FirmwareSensor(_BaseSensor):
    _attr_translation_key = "firmware"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "firmware")
    @property
    def native_value(self):
        robot = (self.coordinator.data or {}).get("robot") or {}
        return robot.get("softwareVer") or robot.get("firmware") or robot.get("robot_version")

class SkuSensor(_BaseSensor):
    _attr_translation_key = "sku"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "sku")
    @property
    def native_value(self):
        robot = (self.coordinator.data or {}).get("robot") or {}
        return robot.get("sku")

class ActiveMapIdSensor(_BaseSensor):
    _attr_translation_key = "active_map_id"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "active_map_id")
    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("active_map_id")

class ActiveMapVersionSensor(_BaseSensor):
    _attr_translation_key = "active_map_version"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "active_map_version")
    @property
    def native_value(self):
        return (self.coordinator.data or {}).get("active_map_version")

class MapUrlKnownSensor(_TranslatedStateSensor):
    _attr_translation_key = "map_url_known"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "map_url_known")
    def _raw_value(self):
        return str(bool((self.coordinator.data or {}).get("s3_map_url_known")))

class RoomsCountSensor(_BaseSensor):
    _attr_translation_key = "rooms_count"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "rooms_count")
    @property
    def native_value(self):
        return len(self.coordinator.rooms)

class RoutinesCountSensor(_BaseSensor):
    _attr_translation_key = "routines_count"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "routines_count")
    @property
    def native_value(self):
        routines = (self.coordinator.data or {}).get("routines") or []
        return len(routines) if isinstance(routines, list) else 0

class AvailableRoutinesSensor(_TranslatedStateSensor):
    _attr_translation_key = "available_routines"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "available_routines")
    def _raw_value(self):
        routines = (self.coordinator.data or {}).get("routines") or []
        names = []
        if isinstance(routines, list):
            for item in routines:
                if not isinstance(item, dict):
                    continue
                name = item.get("name") or item.get("routine_type") or item.get("command")
                if name:
                    names.append(str(name))
        return ", ".join(names) if names else None


class _StatusSensor(_BaseSensor):
    def _status(self):
        return (self.coordinator.data or {}).get("status") or {}


class _TranslatedStatusSensor(_StatusSensor, _TranslatedStateSensor):
    pass


class StatusMessageSensor(_TranslatedStatusSensor):
    _attr_translation_key = "status_message"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "status_message")

    def _raw_value(self):
        status = self._status()
        message = status.get("status_message")
        if status.get("mission_error") not in (None, 0, "0", "", False):
            return "Roomba needs attention"
        if status.get("mission_not_ready") not in (None, 0, "0", "", False):
            return "Roomba is not ready"
        return message

    @property
    def extra_state_attributes(self):
        status = self._status()
        live_state = (self.coordinator.data or {}).get("live_state") or {}
        livemap = live_state.get("livemap") if isinstance(live_state.get("livemap"), dict) else {}
        return {
            **telemetry_freshness(self.coordinator.data or {}),
            "raw_status_message": status.get("status_message"),
            "tank_present": status.get("tank_present"),
            "detected_pad": status.get("detected_pad"),
            "mission_phase": status.get("mission_phase"),
            "mission_cycle": status.get("mission_cycle"),
            "mission_error": status.get("mission_error"),
            "operating_mode": status.get("operating_mode"),
            "operating_mode_label": status.get("operating_mode_label"),
            "cleaning_mode": status.get("cleaning_mode"),
            "mission_not_ready": status.get("mission_not_ready"),
            "bin_present": status.get("bin_present"),
            "bin_full": status.get("bin_full"),
            "livemap_path_points_count": livemap.get("path_points_count"),
            "livemap_path_kind": livemap.get("path_kind"),
            "livemap_path_timestamp": livemap.get("path_timestamp"),
        }


class BatterySensor(_StatusSensor):
    _attr_translation_key = "battery"
    _attr_device_class = SensorDeviceClass.BATTERY
    _attr_native_unit_of_measurement = "%"
    _attr_state_class = SensorStateClass.MEASUREMENT

    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "battery")

    @property
    def native_value(self):
        return self._status().get("battery")

    @property
    def icon(self):
        return icon_for_battery_level(
            battery_level=self.native_value,
            charging=_status_is_charging(self._status()),
        )

    @property
    def extra_state_attributes(self):
        return {
            "charging": _status_is_charging(self._status()),
            "battery_icon": self.icon,
        }


class MissionPhaseSensor(_TranslatedStatusSensor):
    _attr_translation_key = "mission_phase"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "mission_phase")
    def _raw_value(self):
        return self._status().get("mission_phase")


class MissionCycleSensor(_TranslatedStatusSensor):
    _attr_translation_key = "mission_cycle"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "mission_cycle")
    def _raw_value(self):
        return self._status().get("mission_cycle")


class MissionErrorSensor(_TranslatedStatusSensor):
    _attr_translation_key = "mission_error"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "mission_error")
    def _raw_value(self):
        value = self._status().get("mission_error")
        return str(value) if value is not None else None






class CleaningModeSensor(_TranslatedStatusSensor):
    _attr_translation_key = "cleaning_mode"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "cleaning_mode")
    def _raw_value(self):
        return self._status().get("cleaning_mode") or self.coordinator.derived_cleaning_mode()
    @property
    def extra_state_attributes(self):
        return {
            "preferred_mode": self.coordinator.preferred_cleaning_mode(),
            "supported_modes": self.coordinator.cleaning_mode_options(),
            "tank_present": self._status().get("tank_present"),
            "detected_pad": self._status().get("detected_pad"),
        }


class OperatingModeSensor(_TranslatedStatusSensor):
    _attr_translation_key = "operating_mode"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "operating_mode")
    def _raw_value(self):
        value = self._status().get("operating_mode")
        return str(value) if value is not None else None
    @property
    def extra_state_attributes(self):
        return {
            "label": self._status().get("operating_mode_label") or self.coordinator.current_operating_mode_label(),
            "supported_operating_modes_bitmask": ((self.coordinator.data or {}).get("robot") or {}).get("cap", {}).get("oMode"),
            "supported_suction_levels": self.coordinator.suction_level_options(),
            "supported_water_levels": self.coordinator.water_level_options(),
        }

class LastEventSensor(_TranslatedStateSensor):
    _attr_translation_key = "last_event"

    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "last_event")

    def _raw_value(self):
        event_state = ((self.coordinator.data or {}).get("_event_state") or {})
        return event_state.get("last_event_type")

    @property
    def extra_state_attributes(self):
        event_state = ((self.coordinator.data or {}).get("_event_state") or {})
        return {
            "title": event_state.get("last_event_title"),
            "message": event_state.get("last_event_message"),
            "event_time": event_state.get("last_event_time"),
        }

class _PositionSensor(_StatusSensor):
    _attr_entity_category = EntityCategory.DIAGNOSTIC
    _attr_entity_registry_enabled_default = False


class PositionXSensor(_PositionSensor):
    _attr_translation_key = "position_x"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "position_x")
    @property
    def native_value(self):
        return self._status().get("x")


class PositionYSensor(_PositionSensor):
    _attr_translation_key = "position_y"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "position_y")
    @property
    def native_value(self):
        return self._status().get("y")


class PositionThetaSensor(_PositionSensor):
    _attr_translation_key = "position_theta"
    def __init__(self, coordinator) -> None:
        super().__init__(coordinator, "position_theta")
    @property
    def native_value(self):
        return self._status().get("theta")

