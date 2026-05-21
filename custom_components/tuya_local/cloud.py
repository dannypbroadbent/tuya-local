import logging
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Any

from homeassistant.core import HomeAssistant
from tuya_sharing import (
    CustomerDevice,
    LoginControl,
    Manager,
    SharingDeviceListener,
    SharingTokenListener,
)
from tuya_sharing.customerapi import CustomerApi, CustomerTokenInfo

from .const import (
    CLOUD_DEVICES_CACHE_TTL,
    CONF_DEVICE_CID,
    CONF_ENDPOINT,
    CONF_LOCAL_KEY,
    CONF_TERMINAL_ID,
    DATA_CLOUD_DEVICES_CACHE,
    DOMAIN,
    TUYA_CLIENT_ID,
    TUYA_RESPONSE_CODE,
    TUYA_RESPONSE_MSG,
    TUYA_RESPONSE_QR_CODE,
    TUYA_RESPONSE_RESULT,
    TUYA_RESPONSE_SUCCESS,
    TUYA_SCHEMA,
)

_LOGGER = logging.getLogger(__name__)

HUB_CATEGORIES = [
    "wgsxj",  # Gateway camera
    "lyqwg",  # Router
    "bywg",  # IoT edge gateway
    "zigbee",  # Gateway
    "wg2",  # Gateway
    "dgnzk",  # Multi-function controller
    "videohub",  # Videohub
    "xnwg",  # Virtual gateway
    "qtyycp",  # Voice gateway composite solution
    "alexa_yywg",  # Gateway with Alexa
    "gywg",  # Industrial gateway
    "cnwg",  # Energy gateway
    "wnykq",  # Smart IR
]

_HOME_DEVICES_PATH = "/v1.0/m/life/ha/home/devices"


def _fetch_home_devices(
    authentication: dict[str, Any],
    home_id: str,
    home_name: str,
) -> tuple[str, str, dict[str, Any] | None]:
    """Fetch device list for one home using a dedicated HTTP session (thread-safe)."""
    api = CustomerApi(
        CustomerTokenInfo(authentication["token_info"]),
        TUYA_CLIENT_ID,
        authentication["user_code"],
        authentication["endpoint"],
        None,
    )
    response = api.get(_HOME_DEVICES_PATH, {"homeId": home_id})
    return home_id, home_name, response


def _merge_home_devices(
    manager: Manager,
    home_name: str,
    home_id: str,
    response: dict[str, Any] | None,
) -> int:
    """Add devices from a home API response into the manager map. Returns count added."""
    if not response or not response.get("success"):
        _LOGGER.warning(
            "Failed to list devices for home %s (%s): %s",
            home_name,
            home_id,
            response,
        )
        return 0
    added = 0
    for item in response["result"]:
        manager.device_map[item["id"]] = CustomerDevice(**item)
        added += 1
    return added


def _fast_update_device_cache(manager: Manager, authentication: dict[str, Any]) -> None:
    """Populate the manager device map without per-device enrichment calls.

    The SDK ``update_device_cache`` loads homes, then for every device also
    calls ``update_device_specification`` and ``update_device_strategy_info``
    (two HTTP round-trips each). tuya-local only needs the list payload for
    config-flow device selection, so those calls are skipped here.
    """
    manager.device_map.clear()
    t0 = time.monotonic()
    manager.user_homes = manager.home_repository.query_homes()
    homes_elapsed = time.monotonic() - t0

    homes = manager.user_homes
    t_devices = time.monotonic()
    if len(homes) <= 1:
        for home in homes:
            _, _, response = _fetch_home_devices(authentication, home.id, home.name)
            _merge_home_devices(manager, home.name, home.id, response)
    else:
        workers = min(len(homes), 6)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(
                    _fetch_home_devices, authentication, home.id, home.name
                ): home
                for home in homes
            }
            for future in as_completed(futures):
                home = futures[future]
                _, _, response = future.result()
                _merge_home_devices(manager, home.name, home.id, response)
    devices_elapsed = time.monotonic() - t_devices

    _LOGGER.info(
        "Cloud device list (fast path): %d homes (%.1fs), %d devices (%.1fs), total %.1fs",
        len(homes),
        homes_elapsed,
        len(manager.device_map),
        devices_elapsed,
        homes_elapsed + devices_elapsed,
    )


def _cloud_devices_from_manager(
    manager: Manager,
    domain_data: dict[str, Any] | None,
) -> dict[str, Any]:
    """Build the config-flow device dict from a populated manager device map."""
    cloud_devices: dict[str, Any] = {}
    for device in manager.device_map.values():
        cloud_device = {
            "category": device.category,
            "id": device.id,
            "ip": device.ip,
            CONF_LOCAL_KEY: device.local_key if hasattr(device, CONF_LOCAL_KEY) else "",
            "name": device.name,
            "node_id": device.node_id if hasattr(device, "node_id") else "",
            "online": device.online,
            "product_id": device.product_id,
            "product_name": device.product_name,
            "uid": device.uid,
            "uuid": device.uuid,
            "support_local": getattr(device, "support_local", False),
            CONF_DEVICE_CID: None,
            "version": None,
            "is_hub": (
                device.category in HUB_CATEGORIES or not hasattr(device, "local_key")
            ),
        }
        _LOGGER.debug("Found device: %s", cloud_device["product_name"])

        existing_id = domain_data.get(cloud_device["id"]) if domain_data else None
        existing_uuid = domain_data.get(cloud_device["uuid"]) if domain_data else None
        existing = existing_id or existing_uuid
        cloud_device["exists"] = existing and existing.get("device")
        if hasattr(device, "node_id") and cloud_device["node_id"]:
            index = "/".join([cloud_device["id"], cloud_device["node_id"]])
        else:
            index = cloud_device["id"]
        cloud_devices[index] = cloud_device
    return cloud_devices


class Cloud:
    """Optional Tuya cloud interface for getting device information."""

    def __init__(self, hass: HomeAssistant):
        self.__login_control = LoginControl()
        self.__authentication = {}
        self.__user_code = None
        self.__qr_code = None
        self.__hass = hass
        self.__error_code = None
        self.__error_msg = None
        # Restore cached authentication
        if cached := self.__hass.data[DOMAIN].get("auth_cache"):
            self.__authentication = cached

    def _clear_devices_cache(self) -> None:
        if DOMAIN in self.__hass.data:
            self.__hass.data[DOMAIN].pop(DATA_CLOUD_DEVICES_CACHE, None)

    def _cache_uid(self) -> str | None:
        if not self.__authentication:
            return None
        return self.__authentication.get("token_info", {}).get("uid")

    def _get_cached_devices(self) -> dict[str, Any] | None:
        cache = self.__hass.data.get(DOMAIN, {}).get(DATA_CLOUD_DEVICES_CACHE)
        if not cache:
            return None
        uid = self._cache_uid()
        if not uid or cache.get("uid") != uid:
            return None
        if time.monotonic() - cache.get("t", 0) > CLOUD_DEVICES_CACHE_TTL:
            return None
        _LOGGER.info(
            "Using cached cloud device list (%d devices, age %.0fs)",
            len(cache["devices"]),
            time.monotonic() - cache["t"],
        )
        return cache["devices"]

    def _store_devices_cache(self, devices: dict[str, Any]) -> None:
        uid = self._cache_uid()
        if not uid:
            return
        self.__hass.data.setdefault(DOMAIN, {})[DATA_CLOUD_DEVICES_CACHE] = {
            "uid": uid,
            "t": time.monotonic(),
            "devices": devices,
        }

    async def async_get_qr_code(self, user_code: str | None = None) -> bool:
        """Get QR code from Tuya server for user code authentication."""
        if not user_code:
            user_code = self.__user_code
            if not user_code:
                _LOGGER.error("Cannot get QR code without a user code")
                return False, {TUYA_RESPONSE_MSG: "QR code requires a user code"}

        response = await self.__hass.async_add_executor_job(
            self.__login_control.qr_code,
            TUYA_CLIENT_ID,
            TUYA_SCHEMA,
            user_code,
        )
        if response.get(TUYA_RESPONSE_SUCCESS, False):
            self.__user_code = user_code
            self.__qr_code = response[TUYA_RESPONSE_RESULT][TUYA_RESPONSE_QR_CODE]
            return self.__qr_code

        _LOGGER.error("Failed to get QR code: %s", response)
        self.__error_code = response.get(TUYA_RESPONSE_CODE, {})
        self.__error_msg = response.get(TUYA_RESPONSE_MSG, "Unknown error")

        return False

    async def async_login(self) -> bool:
        """Login to the Tuya cloud."""
        if not self.__user_code or not self.__qr_code:
            _LOGGER.warning("Login attempted without successful QR scan")
            return False, {}

        success, info = await self.__hass.async_add_executor_job(
            self.__login_control.login_result,
            self.__qr_code,
            TUYA_CLIENT_ID,
            self.__user_code,
        )
        if success:
            self.__authentication = {
                "user_code": self.__user_code,
                "terminal_id": info[CONF_TERMINAL_ID],
                "endpoint": info[CONF_ENDPOINT],
                "token_info": {
                    "t": info["t"],
                    "uid": info["uid"],
                    "expire_time": info["expire_time"],
                    "access_token": info["access_token"],
                    "refresh_token": info["refresh_token"],
                },
            }
            self.__hass.data[DOMAIN]["auth_cache"] = self.__authentication
            self._clear_devices_cache()
        else:
            _LOGGER.warning("Login failed: %s", info)
            self.__error_code = info.get(TUYA_RESPONSE_CODE, {})
            self.__error_msg = info.get(TUYA_RESPONSE_MSG, "Unknown error")
            # Ensure expired authentication is cleared on next attempt
            self.__hass.data[DOMAIN]["auth_cache"] = None
            self.__authentication = {}
        return success

    async def async_get_devices(self) -> dict[str, Any]:
        """Get all devices associated with the account."""
        if cached := self._get_cached_devices():
            return cached

        t0 = time.monotonic()
        token_listener = TokenListener(self.__hass, self)
        manager = Manager(
            TUYA_CLIENT_ID,
            self.__authentication["user_code"],
            self.__authentication["terminal_id"],
            self.__authentication["endpoint"],
            self.__authentication["token_info"],
            token_listener,
        )

        await self.__hass.async_add_executor_job(
            _fast_update_device_cache, manager, self.__authentication
        )

        domain_data = self.__hass.data.get(DOMAIN)
        cloud_devices = _cloud_devices_from_manager(manager, domain_data)
        self._store_devices_cache(cloud_devices)

        _LOGGER.info(
            "Cloud device list ready: %d devices for config flow (%.1fs)",
            len(cloud_devices),
            time.monotonic() - t0,
        )
        return cloud_devices

    async def async_get_datamodel(self, device_id) -> dict[str, Any] | None:
        """Get the data model for the specified device (QueryThingsDataModel)."""
        token_listener = TokenListener(self.__hass, self)
        manager = Manager(
            TUYA_CLIENT_ID,
            self.__authentication["user_code"],
            self.__authentication["terminal_id"],
            self.__authentication["endpoint"],
            self.__authentication["token_info"],
            token_listener,
        )
        response = await self.__hass.async_add_executor_job(
            manager.customer_api.get,
            f"/v1.0/m/life/devices/{device_id}/status",
        )
        _LOGGER.debug("Datamodel response: %s", response)
        if response.get("result"):
            response = response["result"]
        transform = []
        for entry in response.get("dpStatusRelationDTOS"):
            if entry["supportLocal"]:
                transform.append(
                    {
                        "id": entry["dpId"],
                        "name": entry["dpCode"],
                        "type": entry["valueType"],
                        "format": entry["valueDesc"],
                        "enumMap": entry["enumMappingMap"],
                    }
                )
        return transform

    def sync_token_info(self, token_info: dict[str, Any]) -> None:
        """Store a refreshed access token from the sharing API."""
        if not self.__authentication:
            return
        self.__authentication["token_info"] = {
            "t": token_info["t"],
            "uid": token_info["uid"],
            "expire_time": token_info["expire_time"],
            "access_token": token_info["access_token"],
            "refresh_token": token_info["refresh_token"],
        }
        self.__hass.data.setdefault(DOMAIN, {})["auth_cache"] = self.__authentication

    def logout(self) -> None:
        """Logout from the Tuya cloud."""
        _LOGGER.debug("Logging out from Tuya cloud")
        # Clear authentication cache
        if DOMAIN in self.__hass.data:
            self.__hass.data[DOMAIN]["auth_cache"] = None
        self.__authentication = {}
        self._clear_devices_cache()

    @property
    def is_authenticated(self) -> bool:
        """Is the cloud account authenticated?"""
        return True if self.__authentication else False

    @property
    def last_error(self) -> dict[str, Any] | None:
        """The last cloud error code and message, if any."""
        if self.__error_code is not None:
            return {
                TUYA_RESPONSE_MSG: self.__error_msg,
                TUYA_RESPONSE_CODE: self.__error_code,
            }


class DeviceListener(SharingDeviceListener):
    """Device update listener."""

    def __init__(
        self,
        hass: HomeAssistant,
        manager: Manager,
    ):
        self.__hass = hass
        self._manager = manager

    def update_device(
        self,
        device: CustomerDevice,
        updated_status_properties: list[str] | None,
    ) -> None:
        """Device status has updated."""
        _LOGGER.debug(
            "Received update for device %s: %s (properties %s)",
            device.id,
            self._manager.device_map[device.id].status,
            updated_status_properties,
        )

    def add_device(self, device: CustomerDevice) -> None:
        """A new device has been added."""
        _LOGGER.debug(
            "Received add device %s: %s",
            device.id,
            self._manager.device_map[device.id].status,
        )

    def remove_device(self, device_id: str) -> None:
        """A device has been removed."""
        _LOGGER.debug(
            "Received remove device %s: %s",
            device_id,
            self._manager.device_map[device_id].status,
        )


class TokenListener(SharingTokenListener):
    """Persist refreshed tokens during cloud API use."""

    def __init__(self, hass: HomeAssistant, cloud: Cloud | None = None):
        self.__hass = hass
        self.__cloud = cloud

    def update_token(self, token_info: dict[str, Any]) -> None:
        """Update the token information."""
        _LOGGER.debug("Token updated")
        if self.__cloud is not None:
            self.__cloud.sync_token_info(token_info)
