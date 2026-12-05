# Roomba v4 - Home Assistant Integration

Custom Home Assistant integration for controlling and monitoring **iRobot Roomba** devices via the cloud API.

---

## ✨ Features

* Start / pause / stop cleaning
* Return to dock
* View cleaning status
* Battery level monitoring
* Room / mission support *(if supported by your model)*
* Cloud-based communication (no local setup required)


---

## 📦 Installation

[![Open your Home Assistant instance and open a repository inside the Home Assistant Community Store.](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=a-mavrides&repository=roomba_v4&category=integration)


### Option 1: HACS (Recommended)

1. Open **HACS**
2. Click the **3-dot menu** → *Custom repositories*
3. Add this repository:

   ```
   https://github.com/a-mavrides/roomba_v4
   ```
4. Category: **Integration**
5. Click **Install**
6. Restart Home Assistant

---

### Option 2: Manual Installation

1. Download the latest release from GitHub

2. Extract the contents

3. Copy the folder:

   ```
   custom_components/roomba_v4
   ```

   into your Home Assistant `custom_components` directory

4. Restart Home Assistant

---

## ⚙️ Configuration

After installation:

1. Go to **Settings → Devices & Services**
2. Click **Add Integration**
3. Search for **Roomba v4**
4. Enter your iRobot account credentials

---

## 🔐 Authentication

This integration uses your **iRobot cloud account**.

Your credentials are only used to authenticate with iRobot services and are stored securely by Home Assistant.

---

## 🧰 Supported Devices

* iRobot Roomba models with cloud connectivity

> Note: Feature availability may vary depending on your Roomba model and firmware.

### Verified devices

| Model | SKU / firmware | Confirmation |
| --- | --- | --- |
| Roomba 105 | See the Version 4.0.3 notes below | Phone-started automation, restart during a run, and Spot Clean through automatic return and docking. |
| Roomba V400 (`Roomba_V400`) | SKU `G185240`; firmware `p25-405+9.3.7+I4.6.150` | Community-confirmed cloud login, controls, telemetry, and map camera by [@aBelm-byte](https://github.com/aBelm-byte) in [issue #7](https://github.com/a-mavrides/roomba_v4/issues/7). |

The V400 report used an iRobot account with country **FR** and connected on the
first attempt. Start / pause / stop / return-to-base, battery level, status
message, mission phase, and the map camera were reported working, with about
32 entities created and `commands_supported_yet: true`. A start → pause → dock
sequence was tested, with the robot responding within two minutes.

The contributor reported that local control is unavailable on that V400
firmware; this integration's cloud connection worked. These findings apply to
the model and firmware above; other combinations still need confirmation.

---

## 🐞 Troubleshooting

* Ensure your Roomba is connected to the internet
* Verify your iRobot account credentials
* On the V400 configuration reported in [issue #7](https://github.com/a-mavrides/roomba_v4/issues/7), room cleaning may show only `room1` until a new map is made; the contributor described this as expected.
* Check Home Assistant logs:

  ```
  Settings → System → Logs
  ```

---

## 📜 Logs & Debugging

To enable debug logging, add the following to your `configuration.yaml`:

```yaml
logger:
  logs:
    custom_components.roomba_v4: debug
```

---

## 🤝 Contributing

Contributions are welcome!

* Fork the repository
* Create a feature branch
* Submit a pull request

---

## 🐛 Issues

If you encounter any problems, please open an issue:

👉 https://github.com/a-mavrides/roomba_v4/issues

---

## Spot Clean from the map

With Xiaomi Vacuum Map Card v2.4.1+, add the mode in
[examples/lovelace-spot-clean.yaml](examples/lovelace-spot-clean.yaml) to the
card's `map_modes` list alongside your Rooms mode. Use this integration's
camera calibration; its coordinates are in millimeters and the example converts
them to meters for `roomba_v4.spot_clean`.

Choose **Spot Clean** in the selector below the map, tap the desired point,
then press the blue Clean/play button to the right of the selector. Selecting a
point does not start the robot. If you have multiple Roomba integrations, add
the target robot's `entry_id` to the mode's `service_data`.

## Current limitations

Manual map/floor selection is not currently supported. Room selection uses the
currently active map. J7+ map downloads remain unverified. The V400 community
report noted a single `room1` entry until a new map is made; see Troubleshooting
above.

## Version 4.0.3

- Fix live mission updates, MQTT acknowledgements and dynamic robot deployment topics.
- Preserve routes across restarts and separate cleaning and return trails.
- Improve map rendering and retain the vendor's wall geometry.
- Add targeted Spot Clean and the map-card configuration example above.
- Expose telemetry freshness and validate room selections before sending commands.

Verified on Roomba 105, including phone-started automation, restart during a run,
and a Spot Clean cycle through automatic return and docking. See Verified devices
above for the community-confirmed V400 model and firmware. Other model/firmware
combinations require confirmation. Back up Home Assistant before updating, then restart it
after replacing the integration files.

## 📄 License

This project is licensed under the MIT License.

---

## ⚠️ Disclaimer

This is a **custom integration** and is not affiliated with or endorsed by iRobot.
