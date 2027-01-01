"""Convert a pinned Shanghai OpenStreetMap PBF into an insert-only MySQL seed."""
import argparse
from collections import Counter
import hashlib
import json
import math
from pathlib import Path
import re

SHA256 = "62f155ec3551a21a89a5841c0bc839d95ca980901f0c3b9a9072da85c5195afd"
SOURCE = "https://download.geofabrik.de/asia/china/shanghai/shanghai-260101.osm.pbf"
LICENCE = "https://opendatacommons.org/licenses/odbl/1-0/"
ATTRIBUTION = ("© OpenStreetMap contributors https://www.openstreetmap.org/copyright . "
               f"Shanghai restaurant node subset via Geofabrik {SOURCE} . "
               f"Derived database released under ODbL 1.0 {LICENCE}")
CATEGORY = "上海餐饮"
HAN = re.compile("[一-鿿]")


def restaurants(snapshot):
    import osmium
    nodes = osmium.FileProcessor(str(snapshot), osmium.osm.NODE)
    for n in nodes.with_filter(osmium.filter.TagFilter(("amenity", "restaurant"))):
        yield n.id, n.location.lon, n.location.lat, n.tags


def clean(value, limit):
    if not isinstance(value, str) or not value.strip() or len(value) > limit or not value.isprintable():
        raise ValueError("invalid shop text")
    return value.strip()


def convert(nodes):
    shops, excluded = [], Counter()
    ids, points = set(), set()
    missing_city = 0
    for oid, x, y, tags in nodes:
        if type(oid) is not int or not 0 < oid < 2**64 or oid in ids:
            raise ValueError("invalid or duplicate node ID")
        ids.add(oid)
        if not all(type(v) in (int, float) and math.isfinite(v) for v in (x, y)) or not (
                -180 <= x <= 180 and -90 <= y <= 90):
            raise ValueError("invalid longitude or latitude")
        if not (121.42 <= x <= 121.54 and 31.18 <= y <= 31.27):
            excluded["outside_window"] += 1
            continue
        name = tags.get("name:zh") or tags.get("name", "")
        if not HAN.search(name):
            excluded["no_chinese_name"] += 1
            continue
        city = tags.get("addr:city")
        if city and city not in ("上海市", "上海", "Shanghai"):
            excluded["city_conflict"] += 1
            continue
        street, number = tags.get("addr:street"), tags.get("addr:housenumber")
        if not street or not number:
            excluded["missing_street_or_number"] += 1
            continue
        if not HAN.search(street):
            excluded["no_chinese_street"] += 1
            continue
        if (x, y) in points:
            raise ValueError("duplicate coordinates")
        points.add((x, y))
        missing_city += not city
        address = "上海市" + street + number + ("号" if number.isascii() and number.isdigit() else "")
        shops.append(dict(id=oid, name=clean(name, 128), address=clean(address, 255), x=x, y=y,
                          city_from_window=not city))
    if not shops:
        raise ValueError("no qualifying shops")
    shops.sort(key=lambda s: s["id"])
    return dict(attribution=ATTRIBUTION, source_nodes=len(ids), excluded=dict(excluded),
                imported=len(shops), city_from_window=missing_city, shops=shops)


def seed_sql(rows):
    # Byte literals keep untrusted source text independent of SQL escaping modes.
    def literal(value):
        return "0x" + value.encode("utf-8").hex()

    category = literal(CATEGORY)
    selects = "\nUNION ALL\n".join(
        f"SELECT {r['id']}, {literal(r['name'])}, 1, '', {literal(r['address'])}, "
        f"{r['x']!r}, {r['y']!r} WHERE @empty_shop_fixture" for r in rows)
    return f"""-- {ATTRIBUTION}
-- Source SHA-256 {SHA256}
START TRANSACTION;
SET @empty_shop_fixture = DATABASE() = 'hmdp_public_shops'
  AND NOT EXISTS (SELECT 1 FROM tb_shop_type)
  AND NOT EXISTS (SELECT 1 FROM tb_shop)
  AND NOT EXISTS (SELECT 1 FROM shop_geo_versions);
INSERT INTO tb_shop_type (id,name,sort)
SELECT 1,{category},1 WHERE @empty_shop_fixture;
INSERT INTO tb_shop (id,name,type_id,images,address,x,y)
{selects};
SELECT ROW_COUNT() AS inserted_shops;
COMMIT;
"""


def build(snapshot, output):
    with snapshot.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != SHA256:
            raise ValueError("snapshot SHA-256 mismatch; review upstream changes before refreshing")
    manifest = convert(restaurants(snapshot))
    sql = seed_sql(manifest["shops"]).encode()
    manifest.update(source_sha256=SHA256, sql_sha256=hashlib.sha256(sql).hexdigest())
    output.mkdir(parents=True, exist_ok=True)
    (output / "shops.json").write_text(json.dumps(manifest, indent=2, ensure_ascii=False) + "\n", encoding="utf8")
    (output / "shops.sql").write_bytes(sql)
    return manifest


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("snapshot", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    result = build(args.snapshot, args.output)
    print(ATTRIBUTION)
    print("Imported candidates:", result["imported"], "excluded:", result["excluded"])
