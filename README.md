# Eloverblik Nordpool Integration

Combines Eloverblik hourly consumption data with Nord Pool spot prices to create:
- Long-term energy statistics (`eloverblik_nordpool:consumption_...` and `eloverblik_nordpool:total_cost_...`)
- Hourly sensors (today/tomorrow adjusted prices + grid tariffs)
- Direct Energy Dashboard support (consumption + cost entities)

## Installation
1. HACS → Integrations → Add repository → `GKHerping/eloverblik-nordpool`
2. Restart Home Assistant
3. Configuration → Integrations → Add "Eloverblik Nordpool Integration"

## Update to and after Home Assistant v2026.11 / eloverblik-nordpool v1.1.0
To update past Home Assistant 2026.11 it may be necessary to remove the watermark. This is caused by an error of converting UTC to local timezone (thanks to [kmbdk](https://github.com/kmbdk)).
1. Delete the statistics recording.
   a. Home Assistant UI
   b. Settings
   c. Tools
   d. Statistics
   e. Search for eloverblik_nordpool
   f. Delete date range for both `consumption` and `total cost`.
2. Stop Home Assistant
3. Go into your home assistant folder and navigate to: `./config/.storage` and delete the eloverblik watermark `eloverblik_nordpool_watermarks_TOKEN`
4. Restart Home Assistant
5. Integration reloads all data from eloverblik with corrected date stamps starting from current day and backwards. 

## Configuration
All via config flow:
- Eloverblik refresh token
- Metering point ID
- Nord Pool config entry ID
- Optional: fortjeneste (DKK/kWh), VAT %

## Energy Dashboard
- Grid consumption → `eloverblik_nordpool:consumption_...`
- Cost → `eloverblik_nordpool:total_cost_...` (auto-linked)

## Support
- [Issues](https://github.com/GKHerping/eloverblik-nordpool/issues)
- [Documentation](https://github.com/GKHerping/eloverblik-nordpool/blob/main/README.md)
