from __future__ import annotations

from homeassistant.components.select import SelectEntity
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from . import RoombaV4ConfigEntry
from .const import DOMAIN
from .entity import RoombaV4Entity
from .localization import state_key


async def async_setup_entry(hass: HomeAssistant, entry: RoombaV4ConfigEntry, async_add_entities: AddEntitiesCallback) -> None:
    coordinator = hass.data[DOMAIN][entry.entry_id]
    entities: list[SelectEntity] = [RoombaRoomSelect(coordinator), PreferredCleaningModeSelect(coordinator)]
    if coordinator.suction_level_options():
        entities.append(PreferredSuctionLevelSelect(coordinator))
    if coordinator.water_level_options():
        entities.append(PreferredWaterLevelSelect(coordinator))
    async_add_entities(entities)


class RoombaRoomSelect(RoombaV4Entity, SelectEntity):
    _attr_translation_key = "room_select"
    def __init__(self, coordinator) -> None:
        RoombaV4Entity.__init__(self, coordinator, "room_select")

    @property
    def options(self) -> list[str]:
        return self.coordinator.rooms or []

    @property
    def current_option(self) -> str | None:
        return self.coordinator.selected_room

    async def async_select_option(self, option: str) -> None:
        await self.coordinator.async_select_room(option)


class _BasePreferenceSelect(RoombaV4Entity, SelectEntity):
    _attr_entity_category = None

    @property
    def extra_state_attributes(self):
        return {
            "note": "This select stores the preference Home Assistant will send with the next supported cleaning command.",
        }


class PreferredCleaningModeSelect(_BasePreferenceSelect):
    _attr_translation_key = "preferred_cleaning_mode"
    def __init__(self, coordinator) -> None:
        RoombaV4Entity.__init__(self, coordinator, "preferred_cleaning_mode")

    @property
    def options(self) -> list[str]:
        return [state_key(option) for option in self.coordinator.cleaning_mode_options()]

    @property
    def current_option(self) -> str | None:
        option = self.coordinator.preferred_cleaning_mode()
        return state_key(option) if option is not None else None

    async def async_select_option(self, option: str) -> None:
        raw_options = {state_key(raw): raw for raw in self.coordinator.cleaning_mode_options()}
        await self.coordinator.async_set_preferred_cleaning_mode(raw_options.get(option, option))


class PreferredSuctionLevelSelect(_BasePreferenceSelect):
    _attr_translation_key = "preferred_suction_level"
    def __init__(self, coordinator) -> None:
        RoombaV4Entity.__init__(self, coordinator, "preferred_suction_level")

    @property
    def options(self) -> list[str]:
        return [state_key(option) for option in self.coordinator.suction_level_options()]

    @property
    def current_option(self) -> str | None:
        option = self.coordinator.preferred_suction_level()
        return state_key(option) if option is not None else None

    async def async_select_option(self, option: str) -> None:
        raw_options = {state_key(raw): raw for raw in self.coordinator.suction_level_options()}
        await self.coordinator.async_set_preferred_suction_level(raw_options.get(option, option))


class PreferredWaterLevelSelect(_BasePreferenceSelect):
    _attr_translation_key = "preferred_water_level"
    def __init__(self, coordinator) -> None:
        RoombaV4Entity.__init__(self, coordinator, "preferred_water_level")

    @property
    def options(self) -> list[str]:
        return [state_key(option) for option in self.coordinator.water_level_options()]

    @property
    def current_option(self) -> str | None:
        option = self.coordinator.preferred_water_level()
        return state_key(option) if option is not None else None

    async def async_select_option(self, option: str) -> None:
        raw_options = {state_key(raw): raw for raw in self.coordinator.water_level_options()}
        await self.coordinator.async_set_preferred_water_level(raw_options.get(option, option))

