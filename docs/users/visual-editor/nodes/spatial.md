# Spatial

Use these nodes when the *location* of a row matters: which customers live inside a delivery area, which store is closest, how big a region is. You start with ordinary longitude and latitude columns, and no code is needed.

![Four small maps, one per Spatial node. Create points turns coordinates into dots for stores and customers. Buffer draws an area around each store. Spatial match splits the customers into those inside an area and those outside every area. Find nearest links each customer outside to the closest store.](../../../assets/images/concepts/spatial-nodes.svg)

| You want to | Use |
|---|---|
| Turn longitude and latitude columns into points | [Create points](#create-points) |
| Draw an area around each location, such as 15 km around a store | [Buffer](#buffer) |
| Know the size, length or centre of a shape | [Spatial info](#spatial-info) |
| Know how far apart two locations in the same row are | [Distance](#distance) |
| Find which area each location lies in | [Spatial match](#spatial-match) |
| Find the closest store, depot or branch | [Find nearest](#find-nearest) |

!!! info "Where these nodes are available"
    The desktop app and the Docker images include them. For a pip install, run `pip install "flowfile[geo]"`. In [Flowfile Lite](../../deployment/lite.md) they are locked.

## Try it: which customers does each store serve?

The **Store Service Areas** template uses all six nodes on sample data: 8 stores and 240 customers in the Netherlands. Open it from **Help & more → Templates** and run it.

1. **Create points** turns the longitude and latitude of each store into a point. A second one does the same for the customers.
2. **Buffer** draws a service area of 15 km around each store.
3. **Spatial info** measures those areas: about 702 km² each.
4. **Spatial match** checks which customers lie in a service area: 169 do and 71 do not.
5. **Distance** measures how far those 169 customers are from their store. A **Group by** then sums this up per store.
6. **Find nearest** finds the closest store for the other 71.

The first rows of the summary per store:

| store_city | customers_in_area | orders_last_year | average_distance_m |
|---|--:|--:|--:|
| Eindhoven | 28 | 207 | 8,129 |
| Arnhem | 24 | 149 | 8,355 |
| Maastricht | 22 | 166 | 8,856 |

To see the shapes, click the **Buffer** node and set **View** to **Map** in the data preview.

## Three things to know first

### A location is stored in a geometry column

A **geometry column** holds one shape per row: a point, a line or an area (a *polygon*). The data preview shows a shape as text, such as `POINT(4.9 52.37)`, with the longitude first.

[Create points](#create-points) makes this column, and the other five nodes need one. So a spatial flow usually starts with **Create points**. If you already have shapes, such as region borders, see [Use shapes you already have](#use-shapes-you-already-have).

### A coordinate system says what the numbers mean

A **coordinate system** tells Flowfile how to read a pair of numbers. Each one has a code. There are two kinds:

- **Longitude and latitude**, in degrees. The code is `EPSG:4326`. GPS devices, web maps and most address lookups use it, and it is the default here.
- **A flat grid for one country or region**, usually in metres.

You need a grid in two cases: your source data uses one, or you want to give a **Buffer** its distance in metres.

| Area | Grid in metres |
|---|---|
| Netherlands | `EPSG:28992` |
| Great Britain | `EPSG:27700` |
| Germany, Denmark | `EPSG:25832` |
| Somewhere else | Search for the country on [epsg.io](https://epsg.io) and pick a system whose unit is metres |

!!! warning "Do not measure in `EPSG:3857`"
    The list also offers `EPSG:3857`, the system web maps are drawn in. Its metres are stretched, more so further from the equator. A 20 km buffer measured in it reaches only about 12 km in the Netherlands.

### Results are in metres, except the distance of a Buffer { #coordinate-systems-and-units }

| Node | On longitude and latitude | On a grid |
|---|---|---|
| **Distance**, **Find nearest** | Metres | The grid's unit, usually metres |
| **Spatial info**: length | Metres | The grid's unit |
| **Spatial info**: area | Square metres | The grid's unit, squared |
| **Buffer** | **Degrees**, unless you fill in **Measure in** | The grid's unit |

For kilometres, divide by 1,000 in a [Formula](transform.md#formula) node. For square kilometres, divide by 1,000,000.

## ![Create points](../../../assets/images/nodes/geo_create_points.svg){ width="44" height="44" } Create points

Turns two number columns into a point per row. A row with an empty coordinate gets an empty point.

**Settings**

| Setting | Description |
|---|---|
| **X column** | The longitude. On a grid, the easting. |
| **Y column** | The latitude. On a grid, the northing. |
| **Coordinate system** | The system your two columns are *already* in. Default `EPSG:4326`. Pick one from the list or type a code. This is only a label: it does not convert the numbers. |
| **Output column** | Name of the new column. Default `point`. |

!!! tip "X is longitude"
    People often say "latitude, longitude", but **X column** is the longitude. If the two are swapped, the node still runs and the points land in the wrong place. The [map](#see-the-result-on-a-map) shows it at once.

**Example.** With **X column** `lon` and **Y column** `lat`:

| city | lon | lat | point |
|---|--:|--:|---|
| Amsterdam | 4.9 | 52.37 | `POINT(4.9 52.37)` |
| Utrecht | 5.12 | 52.09 | `POINT(5.12 52.09)` |
| Rotterdam | 4.48 | 51.92 | `POINT(4.48 51.92)` |

## ![Buffer](../../../assets/images/nodes/geo_buffer.svg){ width="44" height="44" } Buffer

Draws an area around every shape, reaching a set distance from it. Around a point this is a circle, for example the area a store delivers to.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The shape to draw around. |
| **Distance** | How far the area reaches. Default `1`. A negative distance shrinks a polygon. |
| **Measure in** | The grid that sets the unit of **Distance**. Fill this in when your points are in longitude and latitude. The result comes back in the column's own system. |
| **Output column** | Name of the new column. Default `buffer`. |

!!! warning "Fill in Measure in for longitude and latitude"
    Without it, **Distance** is in degrees: `5` reaches hundreds of kilometres. For 5 km in the Netherlands, set **Distance** to `5000` and **Measure in** to `EPSG:28992`. The [table above](#a-coordinate-system-says-what-the-numbers-mean) lists more grids.

**Example: 20 km around two depots.** The settings are **Geometry column** `point`, **Distance** `20000`, **Measure in** `EPSG:28992` and **Output column** `zone`.

| depot | point | zone |
|---|---|---|
| Hilversum | `POINT(5.17 52.22)` | `POLYGON((…))` |
| Delft | `POINT(4.36 52.01)` | `POLYGON((…))` |

## ![Spatial info](../../../assets/images/nodes/geo_spatial_info.svg){ width="44" height="44" } Spatial info

Measures a shape and adds one column per measure you tick.

**Settings**

| Setting | Description |
|---|---|
| **Geometry column** | The shape to measure. |
| **Add a column for** | What to measure. **Area**, **Length** and **Centroid** are ticked by default. |

A new column is named after the geometry column and the measure. For a column named `zone`:

| Measure | New column | What you get |
|---|---|---|
| **Area** | `zone_area` | The surface of a polygon. `0` for a point or a line. |
| **Length** | `zone_length` | The length of a line, or the outline of a polygon without its holes. `0` for a point. |
| **Centroid** | `zone_centroid` | The centre, as a point. |
| **Bounding box** | `zone_bounding_box` | The smallest upright rectangle that fits around the shape, as a polygon. |
| **Point count** | `zone_point_count` | How many points the shape is drawn with. |

The centroid and the bounding box are geometry columns, so other Spatial nodes can use them.

**Example.** The zones from the Buffer example, in square metres and metres (rounded). That is about 1,249 km² each:

| depot | zone_area | zone_length |
|---|--:|--:|
| Hilversum | 1,248,800,000 | 125,473 |
| Delft | 1,248,700,000 | 125,469 |

## ![Distance](../../../assets/images/nodes/geo_distance.svg){ width="44" height="44" } Distance

Measures how far apart two shapes in the same row are, in a straight line and not along roads. For lines and polygons it measures between their closest edges, so a point inside a polygon is at distance `0`.

**Settings**

| Setting | Description |
|---|---|
| **From column** | The first shape. |
| **To column** | The second shape, in the same coordinate system. |
| **Output column** | Name of the new column. Default `distance`. |

Are the two locations in different tables? Bring them together with a [Join](combine.md#join) first. If you do not know which row belongs to which, use [Find nearest](#find-nearest).

**Example.** Each customer with the depot assigned to them, in metres (rounded):

| city | customer | depot | distance |
|---|---|---|--:|
| Utrecht | `POINT(5.12 52.09)` | `POINT(5.17 52.22)` | 14,864 |
| Rotterdam | `POINT(4.48 51.92)` | `POINT(4.36 52.01)` | 12,973 |

## ![Spatial match](../../../assets/images/nodes/geo_spatial_match.svg){ width="44" height="44" } Spatial match

Joins two tables on location instead of on a shared key, for example customers to the delivery area they live in.

Connect two inputs:

- **Target**, the first input: the rows you want an answer for, such as customers.
- **Universe**, the second input: the rows to compare them with, such as delivery areas.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Relation** | When two rows match. Default **intersects**. |
| **Universe geometry** | The geometry column of the second input, in the same coordinate system. |

Read the relation as a sentence: *target* **is within** *universe*.

| Relation | Two rows match when | For example |
|---|---|---|
| **intersects** | The shapes touch or overlap anywhere. | Roads that cross a region |
| **is within** | The target lies inside the universe. A point exactly on the border does not count. | Customers in a delivery area |
| **contains** | The universe lies inside the target. | Regions with a store in them |
| **touches** | The shapes share a border but do not overlap. | Neighbouring regions |

The node has two outputs:

- **matched**: one row per match, with the columns of both inputs. A customer in three areas gives three rows. If both inputs have a column with the same name, the universe's gets `_right` added.
- **unmatched**: the target rows without any match, including rows without a location.

**Example: which depot serves which city?** The target is the cities from the Create points example, the universe the 20 km zones from the Buffer example. The settings are **Target geometry** `point`, **Relation** **is within** and **Universe geometry** `zone`.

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

Finds the closest rows of a second table for every row of the first, for example the closest depot for each city.

Connect two inputs:

- **Target**, the first input: the rows you want an answer for, such as cities.
- **Universe**, the second input: the rows to search, such as depots.

**Settings**

| Setting | Description |
|---|---|
| **Target geometry** | The geometry column of the first input. |
| **Universe geometry** | The geometry column of the second input, in the same coordinate system. |
| **Number of matches** | How many of the closest rows to keep per target row. Default `1`. |
| **Maximum distance** | Optional. Ignores rows further away than this. A target row with nothing in reach is left out of the result. |
| **Distance column** | Name of the distance column. Default `distance`. |
| **Rank column** | Name of the rank column. Default `nearest_rank`, where `1` is the closest. |

The result has the columns of both inputs, the distance and the rank. If both inputs have a column with the same name, the universe's gets `_right` added. The distance and rank columns need names that neither input uses.

!!! warning "Slow for two large tables"
    Every target row is compared with every universe row: 10,000 rows on both sides is 100 million comparisons. [Filter](transform.md#filter-data) the inputs first. **Maximum distance** makes the result smaller, but not the work.

**Example.** The closest depot per city, in metres (rounded):

| city | point | depot | point_right | distance | nearest_rank |
|---|---|---|---|--:|--:|
| Amsterdam | `POINT(4.9 52.37)` | Hilversum | `POINT(5.17 52.22)` | 24,858 | 1 |
| Utrecht | `POINT(5.12 52.09)` | Hilversum | `POINT(5.17 52.22)` | 14,864 | 1 |
| Rotterdam | `POINT(4.48 51.92)` | Delft | `POINT(4.36 52.01)` | 12,973 | 1 |

With **Maximum distance** `20000`, the Amsterdam row is left out.

## See the result on a map

1. Set the flow's [execution mode](../building-flows.md#flow-settings) to **Development**. A new flow starts in Performance mode, which draws no map.
2. Run the flow.
3. Click a node with a geometry column in its result, and set **View** to **Map** in the data preview.

- Each geometry column has its own colour. Click its name above the map to hide or show it.
- Point at a shape to see the other values of its row.
- The map shows the first 1,000 rows.

The background map comes from OpenStreetMap and needs an internet connection. Without one, the shapes are drawn on a blank background.

??? note "Why is a shape missing from the map?"

    The map says above it what it left out. The reasons are:

    - **Its coordinates are not a longitude and latitude.** A column without a coordinate system is read as longitude and latitude, and a shape outside that range is not drawn. Set **Coordinate system** in Create points.
    - **The column could not be converted.** The map converts every column to longitude and latitude. When that fails, for example on an unknown code, the column is not drawn.
    - **The shapes are very detailed.** The map stops early once its shapes hold more than 250,000 points together. A single shape with more than 20,000 points is drawn as a rectangle around it.
    - **The column stores its shapes in an encoded form.** That is WKB, or WKT in another system than longitude and latitude. Convert it with `geo.from_wkb` or `geo.from_wkt`, as described below.

## Use shapes you already have

Region borders and routes often come as text, such as `POLYGON((4 52, 5 52, 5 53, 4 52))`. This format is called WKT. Flowfile reads it as plain text, so convert it to a geometry column with a [Polars code](transform.md#geometry) node. Here the text is in a column named `shape`:

```python
def add_area(regions: pl.LazyFrame) -> pl.LazyFrame:
    return regions.with_columns(
        area=geo.from_wkt('shape', geo.MultiPolygonXY, crs='EPSG:4326')
    )
```

`crs` is the coordinate system the text is in. `geo.MultiPolygonXY` is the kind of shape: it takes both `POLYGON` and `MULTIPOLYGON` text. Use `geo.PointXY` for points and `geo.LineStringXY` for lines.

On a multi-user server, `geo` is not available in Polars code yet.

## When something goes wrong

| What you see | Why | What to do |
|---|---|---|
| *No geometry column in the input* | The node before it has no geometry column. | Add a **Create points** node first. |
| *"shape" holds String, not a geometry* | The column holds text or numbers. | Use **Create points**, or [convert the text](#use-shapes-you-already-have). |
| *"a" is in EPSG:4326 and "b" in EPSG:28992: bring one onto the other first* | The two columns are in different coordinate systems. | Convert one in a [Polars code](transform.md#geometry) node: `input_df.with_columns(geo.to_crs('b', 'EPSG:4326'))`. |
| *names no coordinate system, so it cannot be moved* | **Measure in** is filled in, but the points have no system. | Set **Coordinate system** in Create points. |
| The buffer covers a whole country | The distance was read as degrees. | Fill in [Measure in](#buffer). |
| Points are in the wrong place on the map | Longitude and latitude are swapped, or the wrong system is set. | Check **X column**, **Y column** and **Coordinate system** in Create points. |

In Python, the same six nodes are [methods on a FlowFrame](../../python-api/reference/flowframe-operations.md#spatial).

---

[← Aggregations](aggregate.md) | [Next: Machine Learning →](ml.md)
