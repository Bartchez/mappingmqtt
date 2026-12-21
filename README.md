# MappingMQTT – Home Assistant Add-on Repository

Dodatek dla Home Assistanta pozwalający tworzyć **wirtualne encje HA** o dowolnej nazwie i typie (`switch`, `light`, `sensor`, `binary_sensor`) oraz mapować je dwukierunkowo do **jednego lub dwóch brokerów MQTT** (zarówno na dowolny temat + typ danych/JSON, jak i jako encje MQTT Discovery / F&Home o własnej nazwie i typie).

## 🚀 Instalacja w Home Assistancie (1 kliknięcie)

[![Dodaj repozytorium do mojego Home Assistanta](https://my.home-assistant.io/badges/supervisor_add_addon_repository.svg)](https://my.home-assistant.io/redirect/supervisor_add_addon_repository/?repository_url=https%3A%2F%2Fgithub.com%2FBartchez%2Fmappingmqtt)

### Lub ręcznie:
1. W Home Assistancie przejdź do **Ustawienia → Dodatki → Sklep z dodatkami**.
2. W prawym górnym rogu kliknij **⋮ (trzy kropki) → Repozytoria**.
3. Wklej adres repozytorium:
   ```
   https://github.com/Bartchez/mappingmqtt
   ```
4. Kliknij **Dodaj**, odśwież stronę sklepu i zainstaluj **MappingMQTT**.

## ✨ Główne funkcje
- **Wirtualne encje Home Assistant** (`switch`, `light`, `sensor`, `binary_sensor`) z własną nazwą, nazwą urządzenia, klasą urządzenia (`device_class`), jednostką (`unit_of_measurement`) i ikoną (`mdi:*`).
- **Tryb jednego lub dwóch brokerów MQTT**: domyślnie pracuje na głównym brokerze HA, z opcją włączenia drugiego (zewnętrznego) brokera docelowego jako mostka.
- **Dwa tryby mapowania po stronie brokera**:
  - **Temat + typ danych**: własny temat stanu/komend, typy `bool` (konfigurowalne `1/0`, `ON/OFF`, `true/false` lub własne), `int`, `float` (z mnożnikiem `scale` i przesunięciem `offset`), `string` oraz `json` (wybrany klucz JSON).
  - **Encja MQTT Discovery / F&Home**: publikacja zmapowanej encji o własnej nazwie i typie po stronie brokera (profil standardowy HA Discovery lub profil **F&Home `r1s1_wp`**).
- **Kierunek mapowania**: dwukierunkowe (`HA ⇄ Broker`), tylko `HA → Broker` lub tylko `Broker → HA`, z wbudowaną ochroną przed pętlą zwrotną (anti-loop).
- **Panel WWW zintegrowany z HA Ingress**: podgląd stanów na żywo, testowanie wartości/przełączanie z poziomu panelu, podgląd logów MQTT na żywo oraz eksport/import konfiguracji JSON.
