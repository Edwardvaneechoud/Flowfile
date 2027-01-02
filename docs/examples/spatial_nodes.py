"""Points, buffers, a match, a nearest-depot lookup, an outline and a grid with the spatial FlowFrame methods."""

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

# 25 kilometres around every depot, and the size of each area in square kilometres.
service_areas = depots.geo_buffer("place", 25, unit="kilometers", output_column="area").drop("place")
sizes = service_areas.geo_spatial_info("area", ["area", "centroid"], unit="kilometers")

# Which shops lie within a depot's service area, and which in none.
served, not_served = shops.geo_spatial_match(service_areas, "place", "area", relation="within")

# The nearest depot per shop within 25 kilometres, and the shops with none that near.
nearest, too_far = shops.geo_find_nearest(depots, "place", "place", unit="kilometers", max_distance=25)
nearest = nearest.select("shop", "depot", "distance")

# One polygon around all shops, and that polygon in squares of 10 kilometres, cut along its edge.
region = shops.geo_build_shapes("place", "convex_hull", output_column="region")
cells = region.geo_make_grid("region", 10, unit="kilometers", per_shape=True, clip=True)
# --8<-- [end:example]

measured = sizes.collect()
assert measured.columns == ["depot", "lon", "lat", "area", "area_area", "area_centroid"]
assert all(abs(value - math.pi * 25**2) / (math.pi * 25**2) < 0.001 for value in measured["area_area"])

assert sorted(served.select("shop", "depot").collect().rows()) == [("Coolsingel", "Delft"), ("Oudegracht", "Hilversum")]
assert not_served.collect()["shop"].to_list() == ["Dam"]

closest = {shop: (depot, distance) for shop, depot, distance in nearest.collect().rows()}
assert {shop: depot for shop, (depot, _) in closest.items()} == {"Oudegracht": "Hilversum", "Coolsingel": "Delft"}
assert 14 < closest["Oudegracht"][1] < 16
assert too_far.collect()["shop"].to_list() == ["Dam"]

assert region.collect().height == 1
squares = cells.geo_spatial_info("grid", ["area"], unit="kilometers").collect()
whole = region.geo_spatial_info("region", ["area"], unit="kilometers").collect()["region_area"].item()
assert squares.columns == ["region", "grid_name", "grid", "grid_area"]
assert squares["grid_area"].max() < 101.5
assert abs(squares["grid_area"].sum() - whole) / whole < 0.005
