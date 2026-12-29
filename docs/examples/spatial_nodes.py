"""Points, buffers, a spatial match and a nearest-depot lookup with the spatial FlowFrame methods."""

import math

# --8<-- [start:example]
import flowfile as ff

shops = ff.from_dict(
    {
        "shop": ["Dam", "Oudegracht", "Coolsingel"],
        "lon": [4.8936, 5.1214, 4.4777],
        "lat": [52.3731, 52.0907, 51.9225],
    }
).geo_create_points("lon", "lat", output_column="place")

depots = ff.from_dict(
    {
        "depot": ["Hilversum", "Delft"],
        "lon": [5.17, 4.36],
        "lat": [52.22, 52.01],
    }
).geo_create_points("lon", "lat", output_column="place")

# A buffer is measured in the units of the coordinates. Longitude and latitude are degrees,
# so measure in the Dutch grid (metres): 25 km around every depot.
service_areas = depots.geo_buffer("place", 25_000, calculation_crs="EPSG:28992", output_column="area").drop("place")
sizes = service_areas.geo_spatial_info("area", ["area", "centroid"])

# Which shops lie within a depot's service area, and which in none.
served, not_served = shops.geo_spatial_match(service_areas, "place", "area", relation="within")

# The nearest depot per shop, with the distance in metres.
nearest = shops.geo_find_nearest(depots, "place", "place").select("shop", "depot", "distance")
# --8<-- [end:example]

measured = sizes.collect()
assert measured.columns == ["depot", "lon", "lat", "area", "area_area", "area_centroid"]
assert all(abs(value - math.pi * 25_000**2) / (math.pi * 25_000**2) < 0.01 for value in measured["area_area"])

assert sorted(served.select("shop", "depot").collect().rows()) == [("Coolsingel", "Delft"), ("Oudegracht", "Hilversum")]
assert not_served.collect()["shop"].to_list() == ["Dam"]

closest = {shop: (depot, metres) for shop, depot, metres in nearest.collect().rows()}
assert {shop: depot for shop, (depot, _) in closest.items()} == {
    "Dam": "Hilversum",
    "Oudegracht": "Hilversum",
    "Coolsingel": "Delft",
}
assert 25_000 < closest["Dam"][1] < 26_500
