# Spatial

Spatial actions work with locations and shapes. They turn coordinates into points, draw service areas, measure distances and surfaces, and combine two datasets by location instead of by key.

| Action | What it does |
|---|---|
| [Create points](#create-points) | Turn longitude and latitude columns into a point per row |
| [Buffer](#buffer) | Draw an area around every shape at a set distance |
| [Spatial info](#spatial-info) | Measure a shape: area, length, centroid, bounding box, point count |
| [Distance](#distance) | Measure the distance between two shapes in the same row |
| [Spatial match](#spatial-match) | Match two datasets on how their shapes relate, such as points inside areas |
| [Find nearest](#find-nearest) | Find the closest rows of a second dataset for every row of the first |

!!! info "Availability"
    The desktop app and the Docker images include the Spatial nodes. A pip install needs the `geo` extra: `pip install "flowfile[geo]"`. The browser-only [Flowfile Lite](../../deployment/lite.md) build does not include them.

## The pipeline shape

A typical spatial flow assigns locations to areas, here customers to stores:

![Four small maps, one per Spatial node. Create points turns coordinates into dots for stores and customers. Buffer draws an area around each store. Spatial match splits the customers into those inside an area and those outside every area. Find nearest links each customer outside to the closest store.](../../../assets/images/concepts/spatial-nodes.svg)

- **Create points** turns the coordinates of the stores and of the customers into points.
- **Buffer** draws a service area around each store.
- **Spatial match** splits the customers into those inside a service area and those outside all of them.
- **Find nearest** assigns the customers outside every area to the closest store.

The **Store Service Areas** template (**Help & more → Templates**) contains this flow with sample data, and also uses Spatial info and Distance.

## Geometry columns

Spatial nodes read and write **geometry columns**. A geometry column holds one shape per row: a point, a line or a polygon. The data preview shows shapes as text, with the x coordinate first: `POINT(4.9 52.37)`.

Create points makes a geometry column from two number columns. Every other Spatial node needs a geometry column as input. Shapes stored as text have to be [converted](#shapes-stored-as-text) first.

## Coordinate systems

A geometry column records which coordinate system its numbers are in, as an EPSG code. There are two kinds:

- A **geographic** system stores longitude and latitude in degrees.
- A **projected** system stores positions on a flat map of one region, usually in metres.

The settings list these systems, and any other EPSG code can be typed. [epsg.io](https://epsg.io) lists the codes per country.

| Code | System | Unit | Use for |
|---|---|---|---|
| `EPSG:4326` | WGS 84 | Degrees | Longitude and latitude. The default. |
| `EPSG:28992` | RD New | Metres | The Netherlands |
| `EPSG:27700` | British National Grid | Metres | Great Britain |
| `EPSG:25832` | ETRS89 / UTM 32N | Metres | Central Europe, between 6° and 12° east |
| `EPSG:3857` | Web Mercator | Metres | Web map backgrounds. Not for measuring: its distances are stretched away from the equator. |

Nodes that compare two geometry columns need both in the same coordinate system.

### Units { #coordinate-systems-and-units }

| Measurement | Geographic system | Projected system |
|---|---|---|
| Distance and length | Metres | The system's unit |
| Area | Square metres | The system's unit, squared |
| **Distance** of a Buffer | Degrees, unless **Measure in** is set | The system's unit |

## ![Create points](../../../assets/images/nodes/geo_create_points.svg){ width="44" height="44" } Create points

Adds a point column made from two number columns.

**Settings**

| Setting | Description |
|---|---|
| **X column** | The longitude, or the easting in a projected system. |
| **Y column** | The latitude, or the northing in a projected system. |
| **Coordinate system** | The system the two columns are in. Default `EPSG:4326`. It describes the numbers and does not convert them. |
| **Output column** | Name of the new column. Default `point`. |

**Output.** The input with the point column added. A row with an empty coordinate gets an empty point.

**Example.** Three customers, with **X column** `lon`, **Y column** `lat` and **Output column** `customer_point`:

| customer | lon | lat | customer_point |
|---|--:|--:|---|
| C1 | 4.9 | 52.37 | `POINT(4.9 52.37)` |
| C2 | 5.12 | 52.09 | `POINT(5.12 52.09)` |
| C3 | 4.48 | 51.92 | `POINT(4.48 51.92)` |

The examples below use these customers and two stores, whose points are in `store_point`: Hilversum at `POINT(5.17 52.22)` and Delft at `POINT(4.36 52.01)`.

## ![Buffer](../../../assets/images/nodes/geo_buffer.svg){ width="44" height="44" } Buffer

Adds a polygon that reaches a set distance around each shape. Around a point it is a circle, such as the area a store serves.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The shape to draw around. |
| **Distance** | How far the polygon reaches. Default `1`. A negative distance shrinks a polygon. |
| **Measure in** | Optional. The projected system that sets the unit of **Distance**. |
| **Output column** | Name of the new column. Default `buffer`. |

!!! warning "Set Measure in for longitude and latitude"
    Without **Measure in**, the distance is in the unit of the geometry column. On longitude and latitude that is degrees, and `5` reaches hundreds of kilometres.

**Output.** The input with the polygon column added, in the coordinate system of the geometry column.

**Example.** A service area of 20 km around each store, with **Geometry column** `store_point`, **Distance** `20000`, **Measure in** `EPSG:28992` and **Output column** `service_area`:

| store | store_point | service_area |
|---|---|---|
| Hilversum | `POINT(5.17 52.22)` | `POLYGON((…))` |
| Delft | `POINT(4.36 52.01)` | `POLYGON((…))` |

## ![Spatial info](../../../assets/images/nodes/geo_spatial_info.svg){ width="44" height="44" } Spatial info

Adds measurements of a shape as new columns.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The shape to measure. |
| **Add a column for** | The measurements to add. **Area**, **Length** and **Centroid** are on by default. |

**Output.** The input with one column per measurement, named after the geometry column:

| Measurement | Column | Value |
|---|---|---|
| **Area** | `<geometry>_area` | Surface of a polygon, `0` for points and lines. |
| **Length** | `<geometry>_length` | Length of a line or of a polygon's outer edge, `0` for points. |
| **Centroid** | `<geometry>_centroid` | Centre of the shape, as a point. |
| **Bounding box** | `<geometry>_bounding_box` | Smallest upright rectangle around the shape, as a polygon. |
| **Point count** | `<geometry>_point_count` | Number of points that make up the shape. |

**Example.** The service areas, with **Area** and **Length** on (rounded):

| store | service_area_area | service_area_length |
|---|--:|--:|
| Hilversum | 1,248,800,000 | 125,473 |
| Delft | 1,248,700,000 | 125,469 |

## ![Distance](../../../assets/images/nodes/geo_distance.svg){ width="44" height="44" } Distance

Adds the straight-line distance between two shapes in the same row. For lines and polygons this is the distance between their closest points, and `0` when they overlap.

**Settings**

| Setting | Description |
|---|---|
| **From column** | The first geometry column. |
| **To column** | The second geometry column. |
| **Output column** | Name of the new column. Default `distance`. |

**Output.** The input with the distance column added.

**Example.** Customers with their assigned store, with **From column** `customer_point` and **To column** `store_point` (metres, rounded):

| customer | customer_point | store_point | distance |
|---|---|---|--:|
| C2 | `POINT(5.12 52.09)` | `POINT(5.17 52.22)` | 14,864 |
| C3 | `POINT(4.48 51.92)` | `POINT(4.36 52.01)` | 12,973 |

## ![Spatial match](../../../assets/images/nodes/geo_spatial_match.svg){ width="44" height="44" } Spatial match

Joins two inputs on how their shapes relate, such as customers inside a service area. The first input, **Target**, holds the rows to match. The second, **Universe**, holds the shapes to match them against.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Relation** | How the shapes must relate. See the table below. Default **intersects**. |
| **Universe geometry** | The geometry column of the second input. |

| Relation | Matches when |
|---|---|
| **intersects** | The two shapes share at least one point. |
| **contains** | The universe shape lies inside the target shape. |
| **is within** | The target shape lies inside the universe shape. A point on the border does not match. |
| **touches** | The two shapes share a border but do not overlap. |

**Output.** Two outputs:

- **matched**: one row per matching pair, with the target's columns followed by the universe's. A target row that matches several universe rows appears once for each. A universe column whose name the target also has gets the suffix `_right`.
- **unmatched**: the target rows without a match, including those without a shape.

**Example.** Customers inside a service area, with **Target geometry** `customer_point`, **Relation** **is within** and **Universe geometry** `service_area`:

=== "matched"

    | customer | customer_point | store | service_area |
    |---|---|---|---|
    | C2 | `POINT(5.12 52.09)` | Hilversum | `POLYGON((…))` |
    | C3 | `POINT(4.48 51.92)` | Delft | `POLYGON((…))` |

=== "unmatched"

    | customer | customer_point |
    |---|---|
    | C1 | `POINT(4.9 52.37)` |

## ![Find nearest](../../../assets/images/nodes/geo_find_nearest.svg){ width="44" height="44" } Find nearest

Finds the closest rows of the second input, **Universe**, for every row of the first, **Target**.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Universe geometry** | The geometry column of the second input. |
| **Number of matches** | How many universe rows to keep per target row. Default `1`. |
| **Maximum distance** | Optional. Leaves out universe rows further away than this. |
| **Distance column** | Name of the distance column. Default `distance`. |
| **Rank column** | Name of the rank column, where `1` is the closest. Default `nearest_rank`. |

**Output.** One row per target row and match: the target's columns, the universe's columns, the distance and the rank. A universe column whose name the target also has gets the suffix `_right`. A target row with nothing within the maximum distance is left out.

Every target row is compared with every universe row, so the node is slow on two large inputs. **Maximum distance** does not make it faster; [filter](transform.md#filter-data) the inputs instead.

**Example.** The closest store per customer, with **Target geometry** `customer_point` and **Universe geometry** `store_point` (metres, rounded):

| customer | store | distance | nearest_rank |
|---|---|--:|--:|
| C1 | Hilversum | 24,858 | 1 |
| C2 | Hilversum | 14,864 | 1 |
| C3 | Delft | 12,973 | 1 |

## Map view

The data preview can draw a result on a map. Run the flow in **Development** [mode](../building-flows.md#flow-settings), select a node whose result has a geometry column, and switch **View** from **Table** to **Map**. The map is not available in Performance mode.

Each geometry column is a separate layer, which the buttons above the map show or hide. Hovering over a shape shows the other values of its row. The background map comes from OpenStreetMap and needs an internet connection.

The map has these limits, and reports above the map what it left out:

| Limit | Behaviour |
|---|---|
| Rows | The first 1,000 rows, or fewer once the shapes hold 250,000 points together. |
| Large shapes | A shape with more than 20,000 points is drawn as its bounding box. |
| Coordinate system | Shapes are converted to longitude and latitude for display. A column that cannot be converted is not drawn. |
| No coordinate system | The numbers are read as longitude and latitude. Shapes outside that range are not drawn. |
| Encoded shapes | WKB columns, and WKT columns in a projected system, are not drawn. |

## Shapes stored as text

Region borders and routes are often delivered as WKT, a text format: `POLYGON((4 52, 5 52, 5 53, 4 52))`. A [Polars code](transform.md#geometry) node converts a WKT column, here `shape`, to a geometry column:

```python
def add_area(regions: pl.LazyFrame) -> pl.LazyFrame:
    return regions.with_columns(
        area=geo.from_wkt('shape', geo.MultiPolygonXY, crs='EPSG:4326')
    )
```

The second argument is the type of shape: `geo.PointXY`, `geo.LineStringXY`, or `geo.MultiPolygonXY` for both `POLYGON` and `MULTIPOLYGON` text. `crs` is the coordinate system the text is in.

`geo` is not available in Polars code on a multi-user server.

## Errors

| Message | Cause | Solution |
|---|---|---|
| *No geometry column in the input* | The input has no geometry column. | Add a **Create points** node before this one. |
| *"shape" holds String, not a geometry* | The column holds text or numbers. | Use **Create points**, or [convert the text](#shapes-stored-as-text). |
| *"a" is in EPSG:4326 and "b" in EPSG:28992* | The two columns are in different coordinate systems. | Convert one in a [Polars code](transform.md#geometry) node: `input_df.with_columns(geo.to_crs('b', 'EPSG:4326'))`. |
| *"point" names no coordinate system* | **Measure in** is set, but the geometry column has no coordinate system. | Set **Coordinate system** in Create points. |

---

[← Aggregations](aggregate.md) | [Next: Machine Learning →](ml.md)
