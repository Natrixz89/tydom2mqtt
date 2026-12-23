# Built by Home Assistant itself: the build only sees this folder, so the
# application is downloaded from the fork at a fixed commit.
# To release an update: change TYDOM2MQTT_REF here and "version" in config.yaml.
FROM python:3.11-alpine3.22

ARG TYDOM2MQTT_REF=cca605efb4211fd5380eef98e5cca6950b1a5d2d

RUN apk upgrade --no-cache

WORKDIR /app

RUN wget -q -O /tmp/src.tar.gz "https://github.com/Natrixz89/tydom2mqtt/archive/${TYDOM2MQTT_REF}.tar.gz" \
    && tar -xzf /tmp/src.tar.gz -C /tmp \
    && cp -r "/tmp/tydom2mqtt-${TYDOM2MQTT_REF}/app/." /app/ \
    && rm -rf /tmp/src.tar.gz "/tmp/tydom2mqtt-${TYDOM2MQTT_REF}" \
    && pip3 install --no-cache-dir -r requirements.txt

CMD [ "python", "-u", "main.py" ]
