# Spatial

Spatial actions work with locations and shapes. They turn coordinates into points, lines and polygons, measure and cut shapes, and combine two datasets by location instead of by key.

| Action | What it does |
|---|---|
| [Create points](#create-points) | Turn longitude and latitude columns into a point per row |
| [Buffer](#buffer) | Draw an area around every shape at a set distance |
| [Spatial info](#spatial-info) | Measure a shape: area, length, centroid, bounding box, point count |
| [Distance](#distance) | Measure the distance between two shapes in the same row |
| [Spatial match](#spatial-match) | Match two datasets on how their shapes relate, such as points inside areas |
| [Find nearest](#find-nearest) | Find the closest rows of a second dataset for every row of the first |
| [Generalize](#generalize) | Draw lines and polygons with fewer points |
| [Spatial process](#spatial-process) | Combine, intersect or cut the polygons in two columns, row by row |
| [Build shapes](#build-shapes) | Turn the points of several rows into a polygon or a line per group |
| [Make grid](#make-grid) | Lay a grid of square cells over shapes, one row per cell |

!!! info "Availability"
    The desktop app and the Docker images include the Spatial nodes. A pip install needs the `geo` extra: `pip install "flowfile[geo]"`. The browser-only [Flowfile Lite](../../deployment/lite.md) build does not include them.

## The pipeline shape

A typical spatial flow assigns locations to areas, here customers to stores:

![Four small maps, one per step. Create points turns coordinates into dots for stores and customers. Buffer draws an area around each store. Spatial match splits the customers into those inside an area and those outside every area. Find nearest links each customer outside to the closest store.](../../../assets/images/concepts/spatial-nodes.svg)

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
| `EPSG:3857` | Web Mercator | Metres | Web map backgrounds. Its metres are stretched away from the equator, so a distance in **Coordinate system units** is not a distance over the ground. |

Nodes that compare or combine two geometry columns need both in the same coordinate system.

## Units

Buffer, Spatial info, Distance, Find nearest, Generalize and Make grid have a **Unit** setting:

| Unit | How it is measured |
|---|---|
| **Metres**, **Kilometres**, **Miles**, **Feet** | Over the ground, in every coordinate system. The geometry column has to name its coordinate system. |
| **Coordinate system units** | Flat, in the unit of the geometry column's own system. In `EPSG:28992` that is metres. In a geographic system it is degrees, which only Buffer, Generalize and Make grid accept. |

An area is in the unit squared, such as square kilometres.

Measurements over the ground follow the shape of the earth and ignore heights. They have these limits:

| Case | Accuracy |
|---|---|
| Buffer around a point | Within 0.05% of the distance, up to 100 km and latitude 65. |
| Buffer, Generalize or Make grid on a tall shape | The shape is measured at its middle latitude. At latitude 52, the distance or the side of a cell is 1% off at the north and south ends of a shape 100 km tall, and 3% off for one 300 km tall. For a country 8° tall, such as mainland France, it is up to 8% off. Buffer and Generalize measure each part of a multi-part shape at its own latitude. A grid uses one latitude for everything it covers. |
| Distance or Find nearest to a line or polygon | Within 0.02% up to 125 km and latitude 65. Longer distances come out too long: at latitude 52 by 0.5% at 1,000 km, 2% at 2,000 km and more than 10% at 3,750 km. Find nearest can then rank the wrong shape first. Between two points every distance is exact. |
| Area of a cut polygon | Spatial process and Make grid cut along straight lines in the coordinate system, and Spatial info measures along the shortest path over the ground. The parts of a polygon with long edges can add up to a slightly different area: 0.2% for a triangle with sides of 35 to 58 km. |
| Buffer across the 180° meridian or close to a pole | Not supported: the run stops with a message. Close means that the distance is more than a fifth of the way to the pole. |
| Other nodes, for shapes across the 180° meridian or a pole | Not supported. The result can be wrong without an error. The distance between two points is correct there. |

## ![Create points](../../../assets/images/nodes/geo_create_points.svg){ width="44" height="44" } Create points

Adds a point column made from two number columns.

**Settings**

| Setting | Description |
|---|---|
| **X column** | The longitude, or the easting in a projected system. |
| **Y column** | The latitude, or the northing in a projected system. |
| **Coordinate system** | The system the two columns are in. Default `EPSG:4326`. It describes the numbers and does not convert them. Without one, the other nodes can only measure in **Coordinate system units**. |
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
| **Distance** | How far the polygon reaches, in the unit below. Default `1`. A negative distance shrinks a polygon. |
| **Unit** | The [unit](#units) of the distance. Default **Metres**. |
| **Measure in** | Optional, shown for **Coordinate system units** only. Another coordinate system to measure the distance in. |
| **Output column** | Name of the new column. Default `buffer`. |

**Output.** The input with the polygon column added, in the coordinate system of the geometry column. A shape that a negative distance shrinks away completely gets an empty value.

**Example.** A service area of 20 km around each store, with **Geometry column** `store_point`, **Distance** `20`, **Unit** **Kilometres** and **Output column** `service_area`:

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
| **Unit** | The [unit](#units) of the length. The area is in this unit squared. Default **Metres**. |

**Output.** The input with one column per measurement, named after the geometry column:

| Measurement | Column | Value |
|---|---|---|
| **Area** | `<geometry>_area` | Surface of a polygon, `0` for points and lines. |
| **Length** | `<geometry>_length` | Length of a line or of a polygon's outer edge, `0` for points. |
| **Centroid** | `<geometry>_centroid` | Centre of the shape, as a point. |
| **Bounding box** | `<geometry>_bounding_box` | Smallest upright rectangle around the shape, as a polygon. |
| **Point count** | `<geometry>_point_count` | Number of points that make up the shape. |

**Example.** The service areas, with **Area** and **Length** on and **Unit** **Kilometres** (rounded):

| store | service_area_area | service_area_length |
|---|--:|--:|
| Hilversum | 1,256.6 | 125.7 |
| Delft | 1,256.6 | 125.7 |

## ![Distance](../../../assets/images/nodes/geo_distance.svg){ width="44" height="44" } Distance

Adds the straight-line distance between two shapes in the same row. For lines and polygons this is the distance between their closest points, and `0` when they overlap.

**Settings**

| Setting | Description |
|---|---|
| **From column** | The first geometry column. |
| **To column** | The second geometry column. |
| **Unit** | The [unit](#units) of the distance. Default **Metres**. |
| **Output column** | Name of the new column. Default `distance`. |

**Output.** The input with the distance column added.

**Example.** Customers with their assigned store, with **From column** `customer_point`, **To column** `store_point` and **Unit** **Kilometres** (rounded):

| customer | customer_point | store_point | distance |
|---|---|---|--:|
| C2 | `POINT(5.12 52.09)` | `POINT(5.17 52.22)` | 14.9 |
| C3 | `POINT(4.48 51.92)` | `POINT(4.36 52.01)` | 13.0 |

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
| **Unit** | The [unit](#units) of the maximum distance and of the distance column. Default **Metres**. |
| **Distance column** | Name of the distance column. Default `distance`. |
| **Rank column** | Name of the rank column, where `1` is the closest. Default `nearest_rank`. |

**Output.** Two outputs:

- **matched**: one row per target row and match, with the target's columns, the universe's columns, the distance and the rank. A universe column whose name the target also has gets the suffix `_right`.
- **unmatched**: the target rows with no universe row within the maximum distance, and those without a shape.

Every target row is compared with every universe row, so the node is slow on two large inputs. **Maximum distance** does not make it faster; [filter](transform.md#filter-data) the inputs instead. Using both outputs can compare them twice.

**Example.** The closest store within 20 km of each customer, with **Target geometry** `customer_point`, **Universe geometry** `store_point`, **Maximum distance** `20` and **Unit** **Kilometres** (rounded):

=== "matched"

    | customer | customer_point | store | store_point | distance | nearest_rank |
    |---|---|---|---|--:|--:|
    | C2 | `POINT(5.12 52.09)` | Hilversum | `POINT(5.17 52.22)` | 14.9 | 1 |
    | C3 | `POINT(4.48 51.92)` | Delft | `POINT(4.36 52.01)` | 13.0 | 1 |

=== "unmatched"

    | customer | customer_point |
    |---|---|
    | C1 | `POINT(4.9 52.37)` |

Without a maximum distance, C1 matches Hilversum at 24.9 km.

## ![Generalize](../../../assets/images/nodes/geo_generalize.svg){ width="44" height="44" } Generalize

Draws lines and polygons with fewer points, so that detailed borders take less space and draw faster.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The lines or polygons to draw again. Points come back unchanged. |
| **Distance** | How far the new outline may be from the points that are left out. Default `100`. |
| **Unit** | The [unit](#units) of the distance. Default **Metres**. |
| **Keep small parts** | Off by default: a small polygon, part or hole disappears. That happens up to about twice the distance across. |
| **Output column** | Name of the new column. Default `generalized`. |

**Output.** The input with the new shape added, in the coordinate system of the geometry column. A shape that disappears completely gets an empty value.

Every row is drawn by itself. Two regions that share a border can end up with a small gap or overlap between them.

**Example.** The service areas of the Buffer example, with **Geometry column** `service_area`, **Distance** `100` and **Unit** **Metres**. Spatial info counted the points and measured the areas in square kilometres (rounded):

| store | points before | points after | area before | area after |
|---|--:|--:|--:|--:|
| Hilversum | 100 | 36 | 1,256.6 | 1,250.7 |
| Delft | 100 | 36 | 1,256.6 | 1,250.7 |

## ![Spatial process](../../../assets/images/nodes/geo_spatial_process.svg){ width="44" height="44" } Spatial process

Makes one shape out of the polygons in two columns of the same row, such as the area that two stores both serve. To bring the polygons of two datasets together in a row, use [Spatial match](#spatial-match) first.

**Settings**

| Setting | Description |
|---|---|
| **First column** | The first polygon column. |
| **Second column** | The second polygon column, in the same coordinate system. |
| **Action** | What to make of the two. See the example below. Default **Intersection**. |
| **Output column** | Name of the new column. Default `processed`. |

**Output.** The input with the new shape added. The value is empty where no area is left.

A missing polygon counts as no area: **Combine** then gives the other polygon, and **Intersection** nothing.

**Example.** One row holds a service area of 40 km around Hilversum as the first column and one around Delft as the second, each 5,026 square kilometres. The areas that each action leaves, in square kilometres (rounded):

| Action | Result | Area |
|---|---|--:|
| **Combine** | The area of both polygons together. | 9,338 |
| **Intersection** | The area the two share. | 714 |
| **Inverse intersection** | The area only one of the two covers. | 8,624 |
| **First without second** | The first polygon with the second cut out of it. | 4,312 |
| **Second without first** | The second polygon with the first cut out of it. | 4,312 |

## ![Build shapes](../../../assets/images/nodes/geo_build_shapes.svg){ width="44" height="44" } Build shapes

Makes one polygon or line out of the points of several rows, such as the route along a list of stops.

**Settings**

| Setting | Description |
|---|---|
| **Point column** | The points to use. A row without a point is left out. |
| **Shape** | What to draw. See the table below. Default **Convex hull**. |
| **Order column** | Shown for **Polygon** and **Line**, which need it. The points are joined from its lowest value to its highest. A point without a value comes last. |
| **Group columns** | Optional. Makes one shape per combination of values. Without a group column, all rows make one shape. |
| **Output column** | Name of the new column. Default `shape`. |

| Shape | What it draws | Points needed |
|---|---|---|
| **Convex hull** | The smallest polygon without dents around all points. | Three that are not on one line |
| **Polygon** | An outline from point to point, closed at the end. | Three |
| **Line** | A line from point to point. | Two |

**Output.** One row per group, with the group columns and the new shape only. A group with too few points gets an empty shape. The rows come in no fixed order.

**Example.** The three customers as stops on one route:

| customer | route | stop | customer_point |
|---|---|--:|---|
| C1 | R1 | 1 | `POINT(4.9 52.37)` |
| C2 | R1 | 2 | `POINT(5.12 52.09)` |
| C3 | R1 | 3 | `POINT(4.48 51.92)` |

With **Point column** `customer_point`, **Shape** **Line**, **Order column** `stop` and **Group columns** `route`:

| route | shape |
|---|---|
| R1 | `LINESTRING(4.9 52.37, 5.12 52.09, 4.48 51.92)` |

## ![Make grid](../../../assets/images/nodes/geo_make_grid.svg){ width="44" height="44" } Make grid

Lays a grid of square cells over shapes, with one row per cell. [Spatial match](#spatial-match) and [Group by](aggregate.md#group-by) can then count what lies in each cell.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The shapes the grid covers. |
| **Cell size** | The length of a side of a cell. Default `1`. |
| **Unit** | The [unit](#units) of the cell size. Default **Kilometres**. |
| **Coverage** | **One grid for all shapes** fills the rectangle around all shapes together. **One grid per shape** gives every row a grid of its own, with only the cells that cover a part of its shape. Default **One grid for all shapes**. |
| **Clip cells to the shape** | Shown for **One grid per shape**, and for polygons only. Cuts the cells along the edge of the shape. |
| **Cell name column** | Name of the column with the cell's name. Default `grid_name`. |
| **Cell column** | Name of the column with the cell. Default `grid`. |

**Output.** One row per cell. A cell is named after its column and row in the grid, counted from the north-west corner: `Grid2_1` is the second cell of the top row.

- **One grid for all shapes** gives the two new columns only.
- **One grid per shape** repeats the columns of a row for each of its cells. A row without a shape is left out.

A run makes at most 1,000,000 cells. With one grid per shape, every cell also carries a copy of its shape, so shapes with very many corner points reach a limit earlier: use [Generalize](#generalize) on them first. Above a limit the run stops with a message. A grid ends at the 180° meridian, where its last cells are narrower. Empty shapes get no cells.

**Example.** The service areas of the Buffer example, with **Geometry column** `service_area`, **Cell size** `15` and **One grid per shape**. The result has nine rows per store. The first three of Hilversum:

| store | service_area | grid_name | grid |
|---|---|---|---|
| Hilversum | `POLYGON((…))` | Grid1_1 | `POLYGON((…))` |
| Hilversum | `POLYGON((…))` | Grid1_2 | `POLYGON((…))` |
| Hilversum | `POLYGON((…))` | Grid1_3 | `POLYGON((…))` |

With **Clip cells to the shape** on, the nine cells add up to the service area of 1,256.6 square kilometres. With **One grid for all shapes**, the result is 35 cells over the rectangle around both areas.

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
| *"point" names no coordinate system* | The unit is metres, kilometres, miles or feet, or **Measure in** is set, but the geometry column has no coordinate system. | Set **Coordinate system** in Create points, or measure in **Coordinate system units** with **Measure in** empty. |
| *"point" is in longitude and latitude, which has no unit of length* | **Unit** is **Coordinate system units** on a geographic system. | Choose metres, kilometres, miles or feet. |
| *(4.9, 95) lies outside the bounds of the CRS*, or *failed to reproject (4.9, 95)* | The numbers do not fit the coordinate system of the column, such as a latitude above 90. | Set the right **Coordinate system** in Create points, or [filter](transform.md#filter-data) the rows out. |
| *Spatial process works on polygons, and "point" holds point geometries*, or the same for Build shapes and points | The column holds the wrong kind of shape. | Choose a column with the right kind. A [Buffer](#buffer) turns points and lines into polygons. |
| *Clipping a grid works on polygons* | **Clip cells to the shape** is on for points or lines. | Turn it off. |
| *Make grid would make 60537450 cells, more than 1000000* | The cells are too small for the area. | Choose a larger **Cell size**, and check its **Unit**. |
| *Buffer cannot draw the zones of 2 rows* | The zones cross the 180° meridian or come too close to a pole. | [Filter](transform.md#filter-data) those rows out. Or move the column to a coordinate system for that area in a [Polars code](transform.md#geometry) node, such as `EPSG:3460` for Fiji, and set **Unit** to **Coordinate system units**. |
| *TopologyException: side location conflict*, or *a polygon that crosses itself has no clear area* | Spatial process or Make grid met a polygon that crosses itself, like a figure eight. It does not say which area it covers. Generalize gives no error and can leave out a part of such a polygon. | Find these rows in a [Polars code](transform.md#geometry) node, here for the column `area`: `input_df.filter(~geo.is_valid_ogc('area'))`. |
| *Find nearest cannot add the column "distance"* | An input already has a column with that name. | Change **Distance column** or **Rank column**. |

---

[← Aggregations](aggregate.md) | [Next: Machine Learning →](ml.md)
