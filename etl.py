"""
End-to-End Spatial ETL Pipeline: Greater Wellington Regional Council (GWRC) ArcGIS Open Data
Layers:
  1. Coastline (MHWS10)
  2. Regional Parks & Forests (Polygons)
  3. Water Quality Monitoring Sites (Points)
  4. Water Treatment Plants (Points)
  5. Metlink Park & Ride Sites (Points) + Public Transport Routes (Lines)
  6. Flood Protection Maintained Watercourses (Lines)
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import subprocess
from pathlib import Path

URLS = {
    "parks": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Parks_P/MapServer/26/query?where=1%3D1&outFields=*&f=geojson",
    "sites": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Our_Environment_P/MapServer/4/query?where=1%3D1&outFields=*&f=geojson",
    "coastline": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Coastline_MHWS10/MapServer/1/query?where=1%3D1&outFields=*&f=geojson",
    "treatment_plants": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/The_Region_P/MapServer/3/query?where=1%3D1&outFields=*&f=geojson",
    "park_and_ride": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Public_Transport_P/MapServer/0/query?where=1%3D1&outFields=*&f=geojson",
    "pt_routes": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Public_Transport_P/MapServer/2/query?where=1%3D1&outFields=*&f=geojson",
    "watercourses": "https://mapping.gw.govt.nz/arcgis/rest/services/GW/Flood_Hazards_Areas/MapServer/0/query?where=1%3D1&outFields=*&f=geojson",
}

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
FILES = {
    "parks": RAW_DIR / "gwrc_regional_parks.geojson",
    "sites": RAW_DIR / "gwrc_water_quality_sites.geojson",
    "coastline": RAW_DIR / "gwrc_coastline.geojson",
    "treatment_plants": RAW_DIR / "gwrc_treatment_plants.geojson",
    "park_and_ride": RAW_DIR / "gwrc_park_and_ride.geojson",
    "pt_routes": RAW_DIR / "gwrc_pt_routes.geojson",
    "watercourses": RAW_DIR / "gwrc_watercourses.geojson",
}
DB_PATH = ROOT / "data" / "warehouse" / "nz_stats.db"
MART_PATH = ROOT / "src" / "data" / "gwrc_spatial_mart.json"


def fetch_all() -> None:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    for key, url in URLS.items():
        dest = FILES[key]
        if not dest.exists():
            subprocess.run(["curl.exe", "-sL", url, "-o", str(dest)], check=True)


def point_in_ring(lon: float, lat: float, ring: list[list[float]]) -> bool:
    inside = False
    n = len(ring)
    j = n - 1
    for i in range(n):
        xi, yi = ring[i][0], ring[i][1]
        xj, yj = ring[j][0], ring[j][1]
        if ((yi > lat) != (yj > lat)) and (
            lon < (xj - xi) * (lat - yi) / ((yj - yi) or 1e-12) + xi
        ):
            inside = not inside
        j = i
    return inside


def point_in_geometry(lon: float, lat: float, geom: dict) -> bool:
    gtype = geom.get("type")
    coords = geom.get("coordinates", [])
    if gtype == "Polygon":
        return bool(coords) and point_in_ring(lon, lat, coords[0])
    if gtype == "MultiPolygon":
        return any(poly and point_in_ring(lon, lat, poly[0]) for poly in coords)
    return False


def simplify_coords(coords: list[list[float]], max_pts: int = 80) -> list[list[float]]:
    if len(coords) <= 2:
        return [[round(p[0], 4), round(p[1], 4)] for p in coords]
    step = max(1, len(coords) // max_pts)
    sampled = coords[::step]
    if sampled[-1] != coords[-1]:
        sampled.append(coords[-1])
    return [[round(p[0], 4), round(p[1], 4)] for p in sampled]


def extract_polygons(geom: dict) -> list[list[list[float]]]:
    gtype = geom.get("type")
    coords = geom.get("coordinates", [])
    rings: list[list[list[float]]] = []
    if gtype == "Polygon" and coords:
        rings.append(coords[0])
    elif gtype == "MultiPolygon":
        for poly in coords:
            if poly:
                rings.append(poly[0])
    return [simplify_coords(r, max_pts=110) for r in rings]


def extract_lines(geom: dict, max_pts: int = 35) -> list[list[list[float]]]:
    gtype = geom.get("type")
    coords = geom.get("coordinates", [])
    if gtype == "LineString" and coords:
        return [simplify_coords(coords, max_pts=max_pts)]
    if gtype == "MultiLineString":
        return [simplify_coords(line, max_pts=max_pts) for line in coords if line]
    return []


def in_rohe(lon: float, lat: float) -> bool:
    return 174.4 <= lon <= 176.6 and -41.7 <= lat <= -40.5


def transform_and_load() -> dict:
    parks_raw = json.loads(FILES["parks"].read_text(encoding="utf-8"))
    sites_raw = json.loads(FILES["sites"].read_text(encoding="utf-8"))
    coast_raw = json.loads(FILES["coastline"].read_text(encoding="utf-8"))
    plants_raw = json.loads(FILES["treatment_plants"].read_text(encoding="utf-8"))
    pr_raw = json.loads(FILES["park_and_ride"].read_text(encoding="utf-8"))
    pt_raw = json.loads(FILES["pt_routes"].read_text(encoding="utf-8"))
    wc_raw = json.loads(FILES["watercourses"].read_text(encoding="utf-8"))

    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.executescript(
        """
        DROP TABLE IF EXISTS dim_parks;
        DROP TABLE IF EXISTS dim_monitoring_sites;
        DROP TABLE IF EXISTS dim_treatment_plants;
        DROP TABLE IF EXISTS dim_park_and_ride;
        DROP TABLE IF EXISTS dim_watercourses;

        CREATE TABLE dim_parks (
            park_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            park_type TEXT NOT NULL,
            owner TEXT NOT NULL,
            hectares REAL NOT NULL,
            weblink TEXT
        );

        CREATE TABLE dim_monitoring_sites (
            site_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            authority TEXT NOT NULL,
            station_type TEXT,
            altitude_m REAL,
            easting REAL,
            northing REAL,
            lon REAL NOT NULL,
            lat REAL NOT NULL,
            in_park_id INTEGER REFERENCES dim_parks(park_id)
        );

        CREATE TABLE dim_treatment_plants (
            plant_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            owner TEXT,
            owner_type TEXT,
            population REAL,
            lon REAL NOT NULL,
            lat REAL NOT NULL
        );

        CREATE TABLE dim_park_and_ride (
            pr_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            line TEXT,
            spaces INTEGER,
            lon REAL NOT NULL,
            lat REAL NOT NULL
        );

        CREATE TABLE dim_watercourses (
            wc_id INTEGER PRIMARY KEY,
            name TEXT NOT NULL,
            scheme TEXT,
            length_km REAL
        );
        """
    )

    # 1. Parks
    parks_out: list[dict] = []
    park_geoms: list[tuple[int, str, dict]] = []
    for feat in parks_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        pid = int(props.get("OBJECTID", 0))
        name = (props.get("Name") or props.get("NAME_2") or "Unknown Park").strip()
        ptype = (props.get("Type") or "Regional Park").strip()
        owner = (props.get("OWNER") or "Greater Wellington").strip()
        hectares = round(float(props.get("Hectares") or 0.0), 1)
        weblink = props.get("Weblink") or ""

        cur.execute(
            "INSERT OR REPLACE INTO dim_parks VALUES (?, ?, ?, ?, ?, ?)",
            (pid, name, ptype, owner, hectares, weblink),
        )
        park_geoms.append((pid, name, geom))
        parks_out.append(
            {
                "id": pid,
                "name": name,
                "type": ptype,
                "owner": owner,
                "hectares": hectares,
                "weblink": weblink,
                "rings": extract_polygons(geom),
            }
        )

    # 2. Water Quality Sites
    sites_out: list[dict] = []
    for feat in sites_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        coords = geom.get("coordinates") or []
        if geom.get("type") != "Point" or len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        if not in_rohe(lon, lat):
            continue

        sid = int(props.get("OBJECTID") or props.get("SiteID") or 0)
        name = (props.get("Name") or props.get("AuxName1") or f"Site {sid}").strip()
        authority = (props.get("RecordingAuthority1") or "GWRC").strip()
        station_type = (props.get("Stationtype") or "").strip()
        try:
            alt = round(float(props["Altitude"]), 1) if props.get("Altitude") not in (None, "") else None
        except (ValueError, TypeError):
            alt = None
        easting = props.get("Easting") or props.get("X")
        northing = props.get("Northing") or props.get("Y")

        matched_park_id = None
        matched_park_name = None
        for pid, pname, pgeom in park_geoms:
            if point_in_geometry(lon, lat, pgeom):
                matched_park_id = pid
                matched_park_name = pname
                break

        cur.execute(
            "INSERT OR REPLACE INTO dim_monitoring_sites VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (sid, name, authority, station_type, alt, easting, northing, lon, lat, matched_park_id),
        )
        sites_out.append(
            {
                "id": sid,
                "name": name,
                "authority": authority,
                "stationType": station_type,
                "altitudeM": alt,
                "easting": easting,
                "northing": northing,
                "lon": round(lon, 5),
                "lat": round(lat, 5),
                "inPark": matched_park_name,
            }
        )

    # 3. Treatment Plants
    plants_out: list[dict] = []
    for feat in plants_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        coords = geom.get("coordinates") or []
        if geom.get("type") != "Point" or len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        if not in_rohe(lon, lat):
            continue
        pid = int(props.get("OBJECTID", 0))
        name = (props.get("plPlantNam") or f"Plant {pid}").strip()
        owner = (props.get("Owner") or "Council / Water Utility").strip()
        owner_type = (props.get("OwnerType") or "").strip()
        pop = props.get("plPopulati")
        cur.execute(
            "INSERT OR REPLACE INTO dim_treatment_plants VALUES (?, ?, ?, ?, ?, ?, ?)",
            (pid, name, owner, owner_type, pop, lon, lat),
        )
        plants_out.append(
            {
                "id": pid,
                "name": name,
                "owner": owner,
                "ownerType": owner_type,
                "population": pop,
                "lon": round(lon, 5),
                "lat": round(lat, 5),
            }
        )

    # 4. Park & Ride Sites
    pr_out: list[dict] = []
    for feat in pr_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        coords = geom.get("coordinates") or []
        if geom.get("type") != "Point" or len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        if not in_rohe(lon, lat):
            continue
        prid = int(props.get("OBJECTID", 0))
        name = (props.get("NAME") or f"Station {prid}").strip()
        line = (props.get("LINE") or "").strip()
        spaces = props.get("SPACES")
        cur.execute(
            "INSERT OR REPLACE INTO dim_park_and_ride VALUES (?, ?, ?, ?, ?, ?)",
            (prid, name, line, spaces, lon, lat),
        )
        pr_out.append(
            {
                "id": prid,
                "name": name,
                "line": line,
                "spaces": spaces,
                "lon": round(lon, 5),
                "lat": round(lat, 5),
            }
        )

    # 5. Coastline Polylines
    coast_lines: list[list[list[float]]] = []
    for feat in coast_raw.get("features", []):
        geom = feat.get("geometry") or {}
        coast_lines.extend(extract_lines(geom, max_pts=25))

    # 6. Public Transport Routes (deduplicated/simplified)
    pt_lines: list[dict] = []
    for feat in pt_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        lines = extract_lines(geom, max_pts=20)
        if lines:
            pt_lines.append(
                {
                    "service": (props.get("SERVICE") or "").strip(),
                    "type": (props.get("ServiceType") or "").strip(),
                    "lines": lines,
                }
            )

    # 7. Flood Protection Watercourses
    watercourses_out: list[dict] = []
    for feat in wc_raw.get("features", []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        wcid = int(props.get("OBJECTID") or props.get("OBJECTID_1") or 0)
        name = (props.get("NAME") or f"Watercourse {wcid}").strip()
        scheme = (props.get("SCHEME") or "").strip()
        length_km = round(float(props.get("Length_km") or 0.0), 2)
        cur.execute(
            "INSERT OR REPLACE INTO dim_watercourses VALUES (?, ?, ?, ?)",
            (wcid, name, scheme, length_km),
        )
        lines = extract_lines(geom, max_pts=25)
        if lines:
            watercourses_out.append(
                {
                    "id": wcid,
                    "name": name,
                    "scheme": scheme,
                    "lengthKm": length_km,
                    "lines": lines,
                }
            )

    conn.commit()
    conn.close()

    mart = {
        "metadata": {
            "source": "Greater Wellington Regional Council (GWRC) ArcGIS Open Data",
            "parkCount": len(parks_out),
            "totalParkHectares": round(sum(p["hectares"] for p in parks_out), 1),
            "sitesLoaded": len(sites_out),
            "sitesInParks": sum(1 for s in sites_out if s["inPark"]),
            "treatmentPlantCount": len(plants_out),
            "parkAndRideCount": len(pr_out),
            "ptRouteCount": len(pt_lines),
            "watercourseCount": len(watercourses_out),
            "coastlineSegments": len(coast_lines),
            "sha256": hashlib.sha256(FILES["sites"].read_bytes()).hexdigest()[:12],
        },
        "coastline": coast_lines,
        "parks": parks_out,
        "sites": sites_out,
        "treatmentPlants": plants_out,
        "parkAndRide": pr_out,
        "ptRoutes": pt_lines,
        "watercourses": watercourses_out,
    }
    MART_PATH.parent.mkdir(parents=True, exist_ok=True)
    MART_PATH.write_text(json.dumps(mart), encoding="utf-8")
    return mart["metadata"]


if __name__ == "__main__":
    fetch_all()
    meta = transform_and_load()
    print("GWRC Multi-Layer Spatial ETL complete:", json.dumps(meta, indent=2))
