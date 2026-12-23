# Changelog

## 3.6.0-fixes.2

- Reconnects by itself after the hub was unreachable, however long it takes
- Waits for the MQTT broker at startup instead of giving up
- Periodic polling (energy meters) no longer stops after an error
- A sounding alarm is shown as triggered, even when the hub also reports it as armed
- `TYDOM_PASSWORD` is used when the Delta Dore cloud is unavailable
- Thermostats are grouped under their own device

## 3.6.0-fixes.1

- tydom2mqtt with 20 open upstream pull requests merged
