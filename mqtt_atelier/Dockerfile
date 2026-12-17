ARG BUILD_FROM
FROM ${BUILD_FROM}

ARG BUILD_VERSION="0.1.0"
LABEL io.hass.version="${BUILD_VERSION}" \
      io.hass.type="addon" \
      io.hass.name="MQTT Atelier" \
      io.hass.description="MQTT discovery workbench for Home Assistant"

ENV LANG=C.UTF-8 \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    ATELIER_DATA_DIR=/data \
    ATELIER_OPTIONS=/data/options.json \
    ATELIER_STATIC_DIR=/opt/mqtt_atelier/static \
    ATELIER_HOST=0.0.0.0 \
    ATELIER_PORT=8765

WORKDIR /opt/mqtt_atelier

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m pip install --no-cache-dir --disable-pip-version-check -r /tmp/requirements.txt \
    && rm -f /tmp/requirements.txt

COPY atelier ./atelier
COPY static ./static
COPY run.sh /run.sh
RUN chmod 755 /run.sh

CMD ["/run.sh"]
