"""Shared entity base for HomeWizard Cloud."""

from __future__ import annotations

from typing import Any

from homeassistant.core import callback
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import DOCS_URL, DOMAIN, MANUFACTURER
from .coordinator import CHANGED_ALL, HomeWizardCloudCoordinator


class HomeWizardCloudEntity(CoordinatorEntity[HomeWizardCloudCoordinator]):
    """Base entity: one device per P1 meter."""

    _attr_has_entity_name = True
    # Which kinds of push (coordinator CHANGED_*) can change this entity.
    _update_on: frozenset[str] = CHANGED_ALL

    def __init__(self, coordinator: HomeWizardCloudCoordinator, key: str) -> None:
        super().__init__(coordinator)
        device_id = coordinator.device_id
        serial = device_id.rsplit("/", 1)[-1]
        self._attr_unique_id = f"{serial}_{key}"
        self._attr_device_info = DeviceInfo(
            identifiers={(DOMAIN, device_id)},
            name=coordinator.config_entry.title,
            manufacturer=MANUFACTURER,
            model="Wi-Fi P1 Meter (cloud)",
            serial_number=serial,
            configuration_url=DOCS_URL,
        )
        self._last_written: tuple[Any, ...] | None = None

    async def async_added_to_hass(self) -> None:
        """Remember the state that Home Assistant writes when adding us."""
        await super().async_added_to_hass()
        self._last_written = (self.available, self.state)

    @callback
    def _handle_coordinator_update(self) -> None:
        """Write the state only when this entity's state actually changed.

        The realtime stream pushes every few seconds; without this every
        entity of the meter would be written each time, unchanged or not.
        """
        if not self.coordinator.last_changed & self._update_on:
            return
        written = (self.available, self.state)
        if written == self._last_written:
            return
        self._last_written = written
        self.async_write_ha_state()
