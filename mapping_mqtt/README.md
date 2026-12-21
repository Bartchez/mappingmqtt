# MappingMQTT – Dodatek Home Assistant

Panel WWW dodatku dostępny jest w panelu bocznym Home Assistanta (**MappingMQTT**, port `8098`).

## Konfiguracja wstępna (zakładka Konfiguracja w HA)
- `ha_mqtt_host` / `ha_mqtt_port` / `ha_mqtt_user` / `ha_mqtt_password` – dane głównego brokera MQTT używanego przez Home Assistanta (np. `core-mosquitto` lub IP serwera MQTT).
- `target_broker_enabled` – włącz, jeśli chcesz mapować wirtualne encje HA na **drugi, zewnętrzny broker MQTT**. Jeśli wyłączone, mapowania odbywają się na głównym brokerze HA.
- Wszystkie ustawienia można również zmieniać na żywo w zakładce **Ustawienia brokerów** w panelu WWW dodatku.
