# Spatial

These six actions work with locations and shapes: they turn coordinates into points, draw zones around them, measure shapes, and combine two datasets on where their rows lie. They follow the Alteryx spatial tools of the same names, with their own settings.

| Action | What it does | Lite |
|---|---|:--:|
| [Create points](#create-points) | Make a point per row from a longitude and a latitude column | |
| [Buffer](#buffer) | Draw a polygon around every geometry at a set distance | |
| [Spatial info](#spatial-info) | Measure a geometry: area, length, centroid, bounding box, point count | |
| [Distance](#distance) | Measure how far apart two geometry columns are, row by row | |
| [Spatial match](#spatial-match) | Match two datasets on how their geometries relate | |
| [Find nearest](#find-nearest) | Find the closest rows of a second dataset for every row of the first | |

!!! info "Not in Flowfile Lite"
    The browser-only [Flowfile Lite](../../deployment/lite.md) edition lists these nodes as locked. The nodes need GeoPolars, which the desktop app and the Docker images include. A pip install needs `pip install "flowfile[geo]"`.

## Geometry columns

Every node here except Create points reads a **geometry column**: a column that holds points, lines or polygons, usually with the coordinate system they are in. The data preview shows its values as text, such as `POINT(4.9 52.37)`. There are two ways to get one:

- **From coordinates**: [Create points](#create-points).
- **From shapes held as text (WKT)**: `geo.from_wkt` in a [Polars code](transform.md#geometry) node. On a multi-user server, `geo` is not available in Polars code yet.

A text column is not a geometry, even when it holds WKT. A geometry column that stores its shapes as WKT, WKB (bytes) or boxes is refused as well, with an error that names the `geo` function to convert it with.

## Seeing the result on a map

After a run, the data preview of a node whose result has a geometry column gets a **View** switch: **Table** or **Map**. The map draws the first 1,000 rows of the result.

- Each geometry column is a layer with its own colour. Click a column above the map to hide or show it.
- Point at a shape to see the other values of its row.
- A column in another coordinate system is moved to longitude and latitude for the map only; the data itself does not change.
- A column that names no coordinate system is read as longitude and latitude. Shapes that fall outside that range are left out, and the map says how many.
- A shape with more than 20,000 points is drawn as its bounding box, and a column that stores its shapes as WKB, or as WKT in another coordinate system, is not drawn. The map says so in both cases.
- A column whose coordinates cannot be moved to longitude and latitude is not drawn, and the map says which one. The other columns are still drawn.
- The map stops before 1,000 rows once the shapes it holds have more than 250,000 points together, and says how many rows it shows.

The map needs a result to read, so it is not offered before a run or in Performance mode. The background comes from OpenStreetMap and needs an internet connection; without one the shapes are drawn on a blank background.

## Coordinate systems and units

A geometry column names its coordinate system by a code, which decides the unit of its measurements:

- **Longitude and latitude**, such as `EPSG:4326`, give positions in degrees.
- **A projected system**, such as the Dutch `EPSG:28992` or the British `EPSG:27700`, gives positions on a flat grid, in metres for both of these.

| Node | On longitude and latitude | On a projected system |
|---|---|---|
| **Buffer** | Degrees, unless **Measure in** names a projected system | The system's unit |
| **Spatial info**: area | Square metres | The system's unit, squared |
| **Spatial info**: length | Metres | The system's unit |
| **Distance**, **Find nearest** | Metres | The system's unit |

Distance, Spatial match and Find nearest compare two geometry columns, and both must be in the same coordinate system. When they are not, the node fails and names the two systems; move one column with `geo.to_crs` in a [Polars code](transform.md#geometry) node.

## ![Create points](../../../assets/images/nodes/geo_create_points.svg){ width="44" height="44" } Create points

Adds a point to every row, made from two number columns. A row where either coordinate is empty gets no point.

**Settings**

| Setting | Description |
|---|---|
| **X column** | The longitude, or the easting in a projected system. |
| **Y column** | The latitude, or the northing in a projected system. |
| **Coordinate system** | The system the two columns are in. Default `EPSG:4326`. Pick one from the list or type another code. It labels the coordinates and does not convert them. Cleared, the points name no coordinate system. |
| **Output column** | Name of the new column. Default `point`. |

### Example: cities on the map

With **X column** `lon`, **Y column** `lat` and the defaults for the rest, the first three columns below give the fourth:

| city | lon | lat | point |
|---|--:|--:|---|
| Amsterdam | 4.9 | 52.37 | `POINT(4.9 52.37)` |
| Utrecht | 5.12 | 52.09 | `POINT(5.12 52.09)` |
| Rotterdam | 4.48 | 51.92 | `POINT(4.48 51.92)` |

## ![Buffer](../../../assets/images/nodes/geo_buffer.svg){ width="44" height="44" } Buffer

Adds a polygon around every point, line or polygon, reaching the set distance away from it: a delivery area around a depot, a safety zone along a pipeline.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The geometry to draw around. |
| **Distance** | How far the polygon reaches. Default `1`. In the unit of the geometry's coordinate system, or of the one under **Measure in**. |
| **Measure in** | Optional. A coordinate system to buffer in. The geometry is moved to that system, buffered there in its unit, and the result is moved back to the column's own system. |
| **Output column** | Name of the new column. Default `buffer`. |

!!! warning "A distance on longitude and latitude is in degrees"
    With **Measure in** empty, a **Distance** of `5` on an `EPSG:4326` column reaches 5 degrees, which is hundreds of kilometres. Name a projected system under **Measure in** to give the distance in metres.

**Measure in** needs a geometry column that names its coordinate system. For a column that names none the node fails; set **Coordinate system** in Create points first.

### Example: a 20 km zone around each depot

The input has a `depot` name and a `point` in `EPSG:4326` for two depots in the Netherlands, Hilversum and Delft. The settings are **Geometry column** `point`, **Distance** `20000`, **Measure in** `EPSG:28992` and **Output column** `zone`.

The result is the same two rows with a `zone` column: a polygon reaching 20 km from each depot, back in `EPSG:4326` so that it can be compared with other longitude and latitude columns.

## ![Spatial info](../../../assets/images/nodes/geo_spatial_info.svg){ width="44" height="44" } Spatial info

Measures a geometry column and adds one column per measure.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The geometry to measure. |
| **Add a column for** | The measures to add, at least one. **Area**, **Length** and **Centroid** are ticked by default. |

Each new column is named after the geometry column and the measure. For a geometry column named `zone`:

| Measure | New column | Result |
|---|---|---|
| **Area** | `zone_area` | The surface of a polygon. `0` for points and lines. |
| **Length** | `zone_length` | The length of a line, or of a polygon's outer ring; the edges of holes are not counted. `0` for points. |
| **Centroid** | `zone_centroid` | The centre, as a point geometry. |
| **Bounding box** | `zone_bounding_box` | The smallest upright rectangle around the shape, as a polygon geometry. |
| **Point count** | `zone_point_count` | The number of points the shape is made of. |

See [Coordinate systems and units](#coordinate-systems-and-units) for the units of area and length. The centroid and the bounding box are geometry columns in the same coordinate system, so other spatial nodes can read them.

### Example: the size of a zone

With **Geometry column** `zone` from the Buffer example, and **Area** and **Length** ticked (rounded here):

| depot | zone_area | zone_length |
|---|--:|--:|
| Hilversum | 1,248,800,000 | 125,473 |
| Delft | 1,248,700,000 | 125,469 |

`zone` is in longitude and latitude, so the area is in square metres (about 1,249 km²) and the length in metres.

## ![Distance](../../../assets/images/nodes/geo_distance.svg){ width="44" height="44" } Distance

Measures the distance between two geometry columns of the same row. Between two points it is the distance from one to the other. For any other pair it is the length of the shortest line between the two shapes, so a point inside a polygon is at distance `0`.

**Settings**

| Setting | Description |
|---|---|
| **From column** | The first geometry. |
| **To column** | The second geometry, in the same coordinate system. |
| **Output column** | Name of the new column. Default `distance`. |

When the second geometry is in another dataset, bring the two together first, for example with a [Join](combine.md#join). To look for the closest row instead of a known one, use [Find nearest](#find-nearest).

### Example: from a customer to the assigned depot

Each row has a `city` and two point columns in `EPSG:4326`, `customer` and `depot`. The settings are **From column** `customer` and **To column** `depot`. The distances are in metres (rounded here):

| city | customer | depot | distance |
|---|---|---|--:|
| Utrecht | `POINT(5.12 52.09)` | `POINT(5.17 52.22)` | 14,864 |
| Rotterdam | `POINT(4.48 51.92)` | `POINT(4.36 52.01)` | 12,973 |

## ![Spatial match](../../../assets/images/nodes/geo_spatial_match.svg){ width="44" height="44" } Spatial match

Matches the rows of two inputs on how their geometries relate, such as which customers lie in which delivery zone. The first input is the **Target**, the second the **Universe**.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Relation** | How the two must relate, read as "target *relation* universe". Default **intersects**. |
| **Universe geometry** | The geometry column of the second input, in the same coordinate system. |

| Relation | A pair matches when |
|---|---|
| **intersects** | The two share at least one point. |
| **contains** | The universe geometry lies inside the target geometry. |
| **is within** | The target geometry lies inside the universe geometry. A point exactly on the border is not within. |
| **touches** | The two share a border without overlapping. |

The node has two outputs:

- **matched** has one row per matching pair: the target's columns, then the universe's. A target row that matches three universe rows comes out three times. A universe column whose name the target already has gets `_right` added.
- **unmatched** has the target rows that matched nothing, with their columns unchanged. A target row without a geometry matches nothing, so it comes out here.

### Example: which depot serves which city

The target is the `city` and `point` columns from the Create points example, and the universe is the `depot` and `zone` columns from the Buffer example. The settings are **Target geometry** `point`, **Relation** **is within** and **Universe geometry** `zone`.

=== "matched"

    | city | point | depot | zone |
    |---|---|---|---|
    | Utrecht | `POINT(5.12 52.09)` | Hilversum | `POLYGON((…))` |
    | Rotterdam | `POINT(4.48 51.92)` | Delft | `POLYGON((…))` |

=== "unmatched"

    | city | point |
    |---|---|
    | Amsterdam | `POINT(4.9 52.37)` |

    Amsterdam lies more than 20 km from both depots.

## ![Find nearest](../../../assets/images/nodes/geo_find_nearest.svg){ width="44" height="44" } Find nearest

Finds, for every row of the first input (**Target**), the nearest rows of the second (**Universe**). The result has one row per match: the target's columns, the universe's columns, the distance and the rank. A universe column whose name the target already has gets `_right` added. Distances are measured as in the [Distance](#distance) node.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Universe geometry** | The geometry column of the second input, in the same coordinate system. |
| **Number of matches** | How many of the nearest universe rows to keep per target row. Default `1`. |
| **Maximum distance** | Optional. Leaves out universe rows further away than this. A target row with nothing in reach is left out of the result. |
| **Distance column** | Name of the distance column. Default `distance`. |
| **Rank column** | Name of the rank column, where `1` is the nearest. Default `nearest_rank`. |

The node fails when an input already has a column with the name of the distance or the rank column. Give that column another name.

!!! warning "Slow for two large inputs"
    Every target row is compared with every universe row, so 10,000 targets and 10,000 universe rows take 100 million comparisons. **Maximum distance** makes the result smaller, not the number of comparisons. [Filter](transform.md#filter-data) both inputs first.

### Example: the closest depot per city

The target has `city` and `point`, the universe `depot` and `point`. With **Target geometry** and **Universe geometry** both `point` and the defaults for the rest (distances in metres, rounded here):

| city | point | depot | point_right | distance | nearest_rank |
|---|---|---|---|--:|--:|
| Amsterdam | `POINT(4.9 52.37)` | Hilversum | `POINT(5.17 52.22)` | 24,858 | 1 |
| Utrecht | `POINT(5.12 52.09)` | Hilversum | `POINT(5.17 52.22)` | 14,864 | 1 |
| Rotterdam | `POINT(4.48 51.92)` | Delft | `POINT(4.36 52.01)` | 12,973 | 1 |

With **Maximum distance** `20000`, the Amsterdam row is left out.

---

[← Aggregations](aggregate.md) | [Next: Machine Learning →](ml.md)
