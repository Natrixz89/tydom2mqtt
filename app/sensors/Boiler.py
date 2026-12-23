import asyncio
import json
import logging

logger = logging.getLogger(__name__)
climate_config_topic = "homeassistant/climate/tydom/{id}/config"
sensor_config_topic = "homeassistant/sensor/tydom/{id}/config"
climate_json_attributes_topic = "climate/tydom/{id}/state"

temperature_command_topic = "climate/tydom/{id}/set_setpoint"
temperature_state_topic = "climate/tydom/{id}/setpoint"
current_temperature_topic = "climate/tydom/{id}/temperature"
mode_state_topic = "climate/tydom/{id}/hvacMode"
mode_command_topic = "climate/tydom/{id}/set_hvacMode"
preset_mode_state_topic = "climate/tydom/{id}/thermicLevel"
preset_mode_command_topic = "climate/tydom/{id}/set_thermicLevel"
out_temperature_state_topic = "sensor/tydom/{id}/temperature"
action_topic = "climate/tydom/{id}/action"
thermostat_availability_topic = "climate/tydom/{id}/availability"

# How long a thermostat must be gone before it is reported as unavailable
THERMOSTAT_GRACE_PERIOD = 30 * 60

# Last published availability, running grace periods, and thermostats known to measure a temperature.
# Shared between messages (one Boiler instance per received message).
_availability = {}
_lost_timers = {}
_measures_temperature = set()

# temperature = current_temperature_topic
# setpoint= temperature_command_topic
# temperature_unit=C
# "modes": ["STOP", "ANTI-FROST","ECO", "COMFORT"],
#####################################
# setpoint (seulement si thermostat)
# temperature (intérieure, seulement si thermostat)
# anticipCoeff 30 (seulement si thermostat)

# thermicLevel STOP ECO ...
# auhorisation "support": ["STOP", "HEATING", "COOLING"]
# hvacMode NORMAL None (si off)
# timeDelay : 0
# tempoOn : False
# antifrost True False
# openingdetected False
# presenceDetected False
# absence False
# LoadSheddingOn False

# outTemperature float
##################################

# climate_json_attributes_topic = "climate/tydom/{id}/state"
# State topic can be the same as the original device attributes topic !


class Boiler:
    def __init__(self, tydom_attributes, tydom_client=None, mqtt=None):
        self.config_topic = None
        self.topic_to_func = None
        self.config = None
        self.device = None
        self.attributes = tydom_attributes
        self.device_id = self.attributes["device_id"]
        self.endpoint_id = self.attributes["endpoint_id"]
        self.id = self.attributes["id"]
        self.name = self.attributes["name"]
        self.mqtt = mqtt
        self.tydom_client = tydom_client
        self.current_temp = None
        self.current_setpoint = None
        self.current_authorization = None
        self.current_thermic_level = None

    @staticmethod
    def read_availability(entity_id, endpoint):
        """Tell from a hub message whether a thermostat can be reached.

        The hub keeps sending the last temperature of a thermostat it lost, but
        no longer marks it "upToDate". The temperature decides, because the hub
        can flag an endpoint in error while its values are still good, and
        setpoints stay valid without the thermostat.

        Returns None when the message says nothing about it.
        """
        data = {elem["name"]: elem for elem in endpoint.get("data") or []}
        temperature = data.get("temperature")
        if temperature is not None:
            if temperature.get("validity") == "upToDate":
                if temperature.get("value") is not None:
                    _measures_temperature.add(entity_id)
                return True
            # Heaters without a thermostat never have a temperature
            if temperature.get("value") is not None:
                return False
        if entity_id in _measures_temperature:
            return None if temperature is None else False

        if any(elem.get("validity") == "upToDate" for elem in data.values()):
            return True
        return False if endpoint.get("error", 0) != 0 else None

    @staticmethod
    def update_availability(entity_id, name, endpoint, mqtt):
        """Publish whether a thermostat can be reached.

        Back at once, but gone only after THERMOSTAT_GRACE_PERIOD without
        interruption: a missed radio message is not an outage.
        """
        available = Boiler.read_availability(entity_id, endpoint)
        if available is None:
            return

        if available:
            timer = _lost_timers.pop(entity_id, None)
            if timer is not None:
                timer.cancel()
            if _availability.get(entity_id) is False:
                logger.info("Thermostat %s is available again", name)
            _availability[entity_id] = True
        elif _availability.get(entity_id) is not False:
            if entity_id not in _lost_timers:
                logger.info(
                    "Thermostat %s: the hub has no current temperature, "
                    "unavailable in %d min if this lasts",
                    name,
                    THERMOSTAT_GRACE_PERIOD // 60,
                )
                _lost_timers[entity_id] = asyncio.get_running_loop().call_later(
                    THERMOSTAT_GRACE_PERIOD, Boiler._set_lost, entity_id, name, mqtt
                )
        Boiler._publish_availability(entity_id, mqtt)

    @staticmethod
    def _set_lost(entity_id, name, mqtt):
        _lost_timers.pop(entity_id, None)
        _availability[entity_id] = False
        logger.warning(
            "Thermostat %s is unavailable: no temperature for %d min "
            "(batteries, radio range?)",
            name,
            THERMOSTAT_GRACE_PERIOD // 60,
        )
        Boiler._publish_availability(entity_id, mqtt)

    @staticmethod
    def _publish_availability(entity_id, mqtt):
        # Unknown right after a start with a lost thermostat: the broker still
        # holds what was published before
        if entity_id in _availability and mqtt is not None:
            mqtt.mqtt_client.publish(
                thermostat_availability_topic.format(id=entity_id),
                "online" if _availability[entity_id] else "offline",
                qos=1,
                retain=True,
            )

    async def setup(self):
        self.config = {}
        self.device = {
            "manufacturer": "Delta Dore",
            "name": self.name,
            "identifiers": self.id,
        }

        # Check if device is an outer temperature sensor
        if "outTemperature" in self.attributes:
            self.config["name"] = "Out Temperature"
            self.device["model"] = "Sensor"
            self.config["device_class"] = "temperature"
            self.config["unit_of_measurement"] = "°C"
            self.config_topic = sensor_config_topic.format(id=self.id)
            self.config["state_topic"] = out_temperature_state_topic.format(id=self.id)
            self.topic_to_func = {}

        # Check if device is a heater with thermostat sensor
        else:
            # set an MQTT entity's name to None to mark it as the main feature
            # of a device
            self.config["name"] = None
            self.device["model"] = "Climate"
            self.config_topic = climate_config_topic.format(id=self.id)
            self.config["temperature_command_topic"] = temperature_command_topic.format(
                id=self.id
            )
            self.config["temperature_state_topic"] = temperature_state_topic.format(
                id=self.id
            )
            self.config["current_temperature_topic"] = current_temperature_topic.format(
                id=self.id
            )
            self.config["modes"] = ["off", "heat", "cool"]
            self.config["mode_state_topic"] = mode_state_topic.format(id=self.id)
            self.config["mode_command_topic"] = mode_command_topic.format(id=self.id)
            if await self.tydom_client.get_thermostat_custom_presets() is None:
                self.config["preset_modes"] = [
                    "STOP",
                    "ANTI_FROST",
                    "ECO",
                    "COMFORT",
                    "AUTO",
                ]
            else:
                self.config["preset_modes"] = [
                    k for k in await self.tydom_client.get_thermostat_custom_presets()
                ]
            self.config["preset_mode_state_topic"] = preset_mode_state_topic.format(
                id=self.id
            )
            self.config["preset_mode_command_topic"] = preset_mode_command_topic.format(
                id=self.id
            )
            self.config["action_topic"] = action_topic.format(id=self.id)
            self.config["availability_topic"] = thermostat_availability_topic.format(
                id=self.id
            )

        self.config["unique_id"] = self.id
        self.config["device"] = self.device

        if self.mqtt is not None:
            self.mqtt.mqtt_client.publish(
                self.config_topic, json.dumps(self.config), qos=0, retain=True
            )

    async def update(self):
        await self.setup()

        if self.mqtt is not None:
            self.current_temp = await self.tydom_client.get_in_memory(
                self.id,
                "current_temp",
            )
            self.current_setpoint = await self.tydom_client.get_in_memory(
                self.id,
                "current_setpoint",
            )
            self.current_authorization = await self.tydom_client.get_in_memory(
                self.id,
                "current_authorization",
            )
            self.current_thermic_level = await self.tydom_client.get_in_memory(
                self.id,
                "current_thermic_level",
            )

            if (
                "authorization" in self.attributes
                and self.attributes["authorization"] is not None
            ):
                self.current_authorization = self.attributes["authorization"]
                await self.tydom_client.set_in_memory(
                    self.id, "current_authorization", self.current_authorization
                )

            if "thermicLevel" in self.attributes:
                self.current_thermic_level = self.attributes["thermicLevel"]
                await self.tydom_client.set_in_memory(
                    self.id, "current_thermic_level", self.current_thermic_level
                )

            if "temperature" in self.attributes:
                self.current_temp = (
                    "0"
                    if self.attributes["temperature"] == "None"
                    else self.attributes["temperature"]
                )
                await self.tydom_client.set_in_memory(
                    self.id, "current_temp", self.current_temp
                )

                self.mqtt.mqtt_client.publish(
                    self.config["current_temperature_topic"],
                    "0"
                    if self.attributes["temperature"] == "None"
                    else self.attributes["temperature"],
                    qos=0,
                    retain=True,
                )

            if "setpoint" in self.attributes:
                self.current_setpoint = (
                    str(self.tydom_client.thermostat_heat_mode_temp_default)
                    if self.attributes["setpoint"] == "None"
                    else self.attributes["setpoint"]
                )
                await self.tydom_client.set_in_memory(
                    self.id, "current_setpoint", self.current_setpoint
                )
                self.mqtt.mqtt_client.publish(
                    self.config["temperature_state_topic"],
                    self.current_setpoint,
                    qos=0,
                    retain=True,
                )

                if await self.tydom_client.get_thermostat_custom_presets() is not None:
                    if self.attributes["setpoint"] is not None:
                        presets = (
                            await self.tydom_client.get_thermostat_custom_presets()
                        )
                        if (
                            len(
                                [
                                    i
                                    for i in presets
                                    if float(presets[i])
                                    == float(self.attributes["setpoint"])
                                ]
                            )
                            == 1
                        ):
                            set_preset = [
                                i
                                for i in presets
                                if float(presets[i])
                                == float(self.attributes["setpoint"])
                            ][0]
                        elif (
                            await self.tydom_client.get_thermostat_custom_current_preset(
                                self.device_id
                            )
                            == "none"
                        ):
                            set_preset = await self.tydom_client.get_thermostat_custom_current_preset(
                                self.device_id
                            )
                        elif float(self.attributes["setpoint"]) == float(
                            presets[
                                await self.tydom_client.get_thermostat_custom_current_preset(
                                    self.device_id
                                )
                            ]
                        ):
                            set_preset = await self.tydom_client.get_thermostat_custom_current_preset(
                                self.device_id
                            )
                        else:
                            set_preset = "none"
                        self.mqtt.mqtt_client.publish(
                            self.config["preset_mode_state_topic"],
                            set_preset,
                            qos=0,
                            retain=True,
                        )

            if self.current_setpoint is not None and self.current_temp is not None:
                if self.current_authorization is not None:
                    if self.current_authorization == "HEATING":
                        if self.current_temp > self.current_setpoint:
                            hvac_action = "idle"
                        else:
                            hvac_action = "heating"
                    elif self.current_authorization == "COOLING":
                        if self.current_temp < self.current_setpoint:
                            hvac_action = "idle"
                        else:
                            hvac_action = "cooling"
                    elif self.current_authorization == "STOP":
                        hvac_action = "off"

                    self.mqtt.mqtt_client.publish(
                        self.config["action_topic"], hvac_action, qos=1, retain=True
                    )
                else:
                    self.mqtt.mqtt_client.publish(
                        self.config["action_topic"],
                        "idle"
                        if self.current_temp > self.current_setpoint
                        else "heating",
                        qos=1,
                        retain=True,
                    )

            if "thermicLevel" in self.attributes and self.attributes["thermicLevel"]:
                if await self.tydom_client.get_thermostat_custom_presets() is None:
                    self.mqtt.mqtt_client.publish(
                        self.config["preset_mode_state_topic"],
                        self.attributes["thermicLevel"],
                        qos=0,
                        retain=True,
                    )
                else:
                    self.mqtt.mqtt_client.publish(
                        self.config["preset_mode_state_topic"],
                        await self.tydom_client.get_thermostat_custom_current_preset(
                            self.device_id
                        ),
                        qos=0,
                        retain=True,
                    )
            if "outTemperature" in self.attributes:
                self.mqtt.mqtt_client.publish(
                    self.config["state_topic"],
                    self.attributes["outTemperature"],
                    qos=0,
                    retain=True,
                )
            # Coherent hvac mode: combine thermicLevel (per-thermostat preset)
            # and authorization (area heat/cool direction). Single publish to
            # avoid the off/cool flicker when both arrive in the same update.
            if (
                self.current_thermic_level is not None
                or self.current_authorization is not None
            ):
                if self.current_thermic_level == "STOP":
                    mode = "off"
                elif self.current_authorization == "STOP":
                    mode = "off"
                elif self.current_authorization == "COOLING":
                    mode = "cool"
                elif self.current_authorization == "HEATING":
                    mode = "heat"
                else:
                    mode = "heat"
                logger.debug(
                    "hvacMode publish %s (thermicLevel=%s authorization=%s)",
                    mode,
                    self.current_thermic_level,
                    self.current_authorization,
                )
                self.mqtt.mqtt_client.publish(
                    self.config["mode_state_topic"],
                    mode,
                    qos=0,
                    retain=True,
                )

    @staticmethod
    async def put_temperature(tydom_client, device_id, boiler_id, set_setpoint):
        logger.info("%s %s %s", boiler_id, "set_setpoint", set_setpoint)
        if not (set_setpoint == ""):
            await tydom_client.put_devices_data(
                device_id, boiler_id, "setpoint", set_setpoint
            )

    @staticmethod
    async def put_hvac_mode(
        tydom_client, device_id, boiler_id, set_hvac_mode, mqtt_client=None
    ):
        logger.info("%s %s %s", boiler_id, "set_hvacMode", set_hvac_mode)
        entity_id = f"{device_id}_{boiler_id}"

        # Two control surfaces are involved:
        #
        #   1. Zone-level HVAC direction (heat pump direction):
        #        PUT /home/hvac/data {"mode": "STOP"|"HEATING"|"COOLING"}
        #      Tydom broadcasts the result via PUT /devices/data (per-thermostat
        #      authorization update) and POST /events/home/hvac.
        #
        #   2. Per-thermostat preset:
        #        PUT /devices/<id>/endpoints/<id>/data thermicLevel = STOP / "" / preset
        #      "STOP" parks the thermostat regardless of zone direction; "" releases
        #      it to follow the zone direction.
        #
        # Mapping HA modes:
        #   - off  : thermicLevel = STOP only (per-thermostat). Does NOT change zone
        #            direction, so siblings sharing the heat pump keep running.
        #   - cool : zone -> COOLING, thermicLevel -> "" (active), reset setpoint
        #   - heat : zone -> HEATING, thermicLevel -> "" (active), reset setpoint
        #
        # Optimistic MQTT publishes give immediate UI feedback; the next push from
        # Tydom (broadcast on the open WebSocket) confirms or corrects the state.
        if set_hvac_mode == "off":
            await tydom_client.put_devices_data(
                device_id, boiler_id, "thermicLevel", "STOP"
            )
            if mqtt_client is not None:
                mqtt_client.publish(
                    mode_state_topic.format(id=entity_id), "off", qos=0, retain=True
                )
                mqtt_client.publish(
                    preset_mode_state_topic.format(id=entity_id),
                    "STOP",
                    qos=0,
                    retain=True,
                )
        elif set_hvac_mode == "cool":
            await tydom_client.put_home_hvac_mode("COOLING")
            await tydom_client.put_devices_data(
                device_id, boiler_id, "thermicLevel", ""
            )
            await tydom_client.put_devices_data(
                device_id,
                boiler_id,
                "setpoint",
                str(tydom_client.thermostat_cool_mode_temp_default),
            )
            if mqtt_client is not None:
                mqtt_client.publish(
                    mode_state_topic.format(id=entity_id), "cool", qos=0, retain=True
                )
        else:
            await tydom_client.put_home_hvac_mode("HEATING")
            await tydom_client.put_devices_data(
                device_id, boiler_id, "thermicLevel", ""
            )
            await tydom_client.put_devices_data(
                device_id,
                boiler_id,
                "setpoint",
                str(tydom_client.thermostat_heat_mode_temp_default),
            )
            if mqtt_client is not None:
                mqtt_client.publish(
                    mode_state_topic.format(id=entity_id), "heat", qos=0, retain=True
                )

    @staticmethod
    async def put_thermic_level(tydom_client, device_id, boiler_id, set_thermic_level):
        if not (set_thermic_level == ""):
            logger.info(
                "Set thermic level (device=%s, level=%s)", device_id, set_thermic_level
            )
            await tydom_client.put_devices_data(
                device_id, boiler_id, "thermicLevel", set_thermic_level
            )
            if await tydom_client.get_thermostat_custom_presets() is not None:
                await tydom_client.set_thermostat_custom_current_preset(
                    device_id, set_thermic_level
                )
                presets = await tydom_client.get_thermostat_custom_presets()
                if (
                    await tydom_client.get_thermostat_custom_current_preset(device_id)
                    != "none"
                ):
                    logger.info(
                        "%s",
                        presets[
                            await tydom_client.get_thermostat_custom_current_preset(
                                device_id
                            )
                        ],
                    )
                    await tydom_client.put_devices_data(
                        device_id,
                        boiler_id,
                        "setpoint",
                        presets[
                            await tydom_client.get_thermostat_custom_current_preset(
                                device_id
                            )
                        ],
                    )
