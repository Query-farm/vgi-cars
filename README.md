<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query US Vehicle Specs, Fuel Economy and Safety Data in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-cars/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-cars/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-cars/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-cars?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/cars/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-cars</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Keyless US-government vehicle data as SQL: EPA fuel economy and powertrain specifications for
every light-duty vehicle sold in the US since model year 1984, NHTSA VIN decoding, the makes and
models NHTSA knows about, safety recalls, owner complaints and NCAP 5-Star crash ratings. No API
key, no account. Every result shares two join keys, `model_year` (`INTEGER`) and `make`
(upper-cased, e.g. `'TOYOTA'`), so you can combine the sources in one query.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/cars/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'cars' AS cars (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-cars@v0.2.0 vgi-cars-worker'
);

-- Compare the fuel economy of every 2024 Toyota Tundra configuration
SELECT model, drive, cylinders, city_mpg, highway_mpg, combined_mpg
FROM cars.main.vehicles(year := 2024, make := 'toyota', model := 'tundra')
ORDER BY combined_mpg DESC, model;

-- Check whether the EPA file is cached and which model years it covers
SELECT cached, vehicle_rows, min_model_year, max_model_year
FROM cars.main.cache_info();

-- Make sure the newest EPA vehicles file is cached
SELECT status, vehicle_rows, max_model_year FROM cars.main.refresh_cache();
```

## Documentation

- **[Orchard: Query US Vehicle Specs, Fuel Economy and Safety Data](https://query.farm/products/orchard/connectors/cars/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/cars/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```bash
make test-unit                 # Python unit tests (offline, fixture server)
make test-sql                  # test/sql/*.test through Haybarn's SQL runner (stdio)
make test-sql TRANSPORT=http   # ...over HTTP (also: launch)
make check                     # everything CI runs, including vgi-lint
make live-check                # opt-in: a few queries against the live EPA/NHTSA services
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
