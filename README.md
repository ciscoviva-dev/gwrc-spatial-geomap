# Greater Wellington Spatial GeoMap — ArcGIS ETL & Warehouse

Automated spatial ETL pipeline ingesting **7 live ArcGIS REST GeoJSON layers** from Greater Wellington Regional Council (`mapping.gw.govt.nz`) into a normalised SQLite spatial warehouse and lightweight BI mart.

## Architecture

```text
GWRC ArcGIS MapServers (7 GeoJSON layers)
   └─► Python Spatial ETL (bounding-box QA, polygon simplification, point-in-polygon join)
          └─► SQLite Spatial Warehouse (dim_parks, dim_monitoring_sites, dim_treatment_plants, dim_park_and_ride, dim_watercourses)
                 └─► BI Spatial Mart (src/data/gwrc_spatial_mart.json)
```

## Data Sources (Live GWRC ArcGIS REST)

- **Regional Parks & Forests (`GW/Parks_P/MapServer/26`):** 10 polygons totalling 33,879.6 ha
- **Water Quality Monitoring Sites (`GW/Our_Environment_P/MapServer/4`):** 1,000 points (NZTM2000 + WGS84), with 6 sites spatially joined inside Regional Parks
- **Water Treatment Plants (`GW/The_Region_P/MapServer/3`):** 91 points
- **Flood Protection Watercourses (`GW/Flood_Hazards_Areas/MapServer/0`):** 133 maintained watercourses
- **Public Transport Routes & Park & Ride (`GW/Public_Transport_P/MapServer/0` & `/2`):** 38 Park & Ride stations and 325 routes
- **Coastline (`GW/Coastline_MHWS10/MapServer/1`):** 1,079 MHWS10 coastline segments

## Run Locally

Uses Python 3.10+ standard library only (plus `curl.exe` on Windows for OS certificate store compatibility):

```bash
python etl.py
```

## Attribution

Data sourced from Greater Wellington Regional Council (GWRC) Open Data (`mapping.gw.govt.nz`).
