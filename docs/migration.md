# Migration from Spotlite 0.10

Version 1.0 beta candidate intentionally removes the monolithic implementation rather
than preserve publicly reachable code that logs credentials and signed URLs.
Legacy applications must migrate explicitly; the existing legacy checkout is not overwritten.

| Old concept | New equivalent |
| --- | --- |
| `Searcher.search_archive` | `SatellogicClient.search` with named bbox/geometry, start/end, product and metadata filters |
| `Searcher.search_archive_for_outcome_id` | `SatellogicClient.outcome` |
| `TileManager.download_tiles` | `SatellogicClient.download_tiles` with verified selected IDs |
| Footprints/GDF | `item.feature()` or `item.metadata()`; convert features to GeoPandas in consumer |
| Task status/captures | `order`, `order_events`, `order_captures`, `list_orders` on V2 API |
| Order create/cancel | `create_order`, `cancel_order` with explicit confirm=True |
| Animation, map heatmaps, subscriptions/email monitor | Not ported; application-level integrations pending |
| Cloud-free basemap, multi-date stacks | Start with archive metadata, screen chips, select matching aligned tiles and mosaic; full compositing pending |

Raw order payloads are contract-specific. Validate against current Satellogic
API documentation; writes are deliberately absent from CLI and never tested
against the live service. Tasks from legacy APIs are not automatically migrated.
No implicit root logger, browser automation, or Gmail OAuth dependencies.

## Migration steps
1. Set credentials/contract using environment variables or an explicit Settings object.
2. Replace legacy search calls with keyword-based searches; handle IncompleteSearch.
3. Render GeoJSON footprints and pass selected IDs to download_tiles.
4. Replace application processing with explicit local transforms and registry analytics.
5. Add appropriate storage/tenant controls and validate against a test contract.
