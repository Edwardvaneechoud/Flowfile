# Data Actions

Every action Flowfile has, by task and by name. On the canvas an action is called a **node**.

The pages group them as the palette does: [Input Sources](input.md), [Transformations](transform.md), [Combine Operations](combine.md), [Aggregations](aggregate.md), [Spatial](spatial.md), [Machine Learning](ml.md) and [Output Operations](output.md).

## Find an action by what you want to do

| You want to | Use |
|---|---|
| Keep only the rows that meet a condition | [Filter data](transform.md#filter-data) |
| Add a calculated column | [Formula](transform.md#formula) |
| Remove duplicate rows | [Drop duplicates](transform.md#drop-duplicates) |
| Fix blanks, stray spaces and inconsistent casing | [Data cleansing](transform.md#data-cleansing) |
| Rename a lot of columns at once | [Rename columns](transform.md#rename-columns) |
| Choose, reorder or drop columns | [Select data](transform.md#select-data) |
| Number the rows | [Add record Id](transform.md#add-record-id) |
| Split one cell's list into separate rows | [Text to rows](transform.md#text-to-rows) |
| Look up values from another table (VLOOKUP) | [Join](combine.md#join) |
| Stack two files that share the same columns | [Union data](combine.md#union-data) |
| Match names that are spelled slightly differently | [Fuzzy match](combine.md#fuzzy-match) |
| Total a bill of materials or roll up a chart of accounts | [Explode hierarchy](combine.md#explode-hierarchy) |
| Run part of the flow only when a condition holds | [Gate](combine.md#gate) |
| Reuse another flow as a single step | [Run Flow](combine.md#run-flow) |
| Total or average per customer, month, region | [Group by](aggregate.md#group-by) |
| Turn row values into columns (crosstab) | [Pivot data](aggregate.md#pivot-data) |
| Turn columns back into rows | [Unpivot data](aggregate.md#unpivot-data) |
| Running total, rank or moving average | [Window functions](aggregate.md#window-functions) |
| Count the rows | [Count records](aggregate.md#count-records) |
| Put rows with a longitude and latitude on the map | [Create points](spatial.md#create-points) |
| Find which zone or region each location lies in | [Spatial match](spatial.md#spatial-match) |
| Find the closest store, depot or branch | [Find nearest](spatial.md#find-nearest) |
| Find the area two regions share, or cut one out of the other | [Spatial process](spatial.md#spatial-process) |
| Draw a route or an outline through points | [Build shapes](spatial.md#build-shapes) |
| Divide an area into equal squares | [Make grid](spatial.md#make-grid) |
| Read every file in a folder | [List files](input.md#list-files) |
| Look at the data before deciding what to do | [Explore data](output.md#explore-data) |
| Save a result colleagues can query and chart | [Write to Catalog](output.md#catalog-writer) |
| Predict a number or a category | [Train Model](ml.md#train-model), then [Apply Model](ml.md#apply-model) |
| Write SQL or Python | [SQL Query](transform.md#sql-query), [Polars code](transform.md#polars-code) or [Python Script](transform.md#python-script) |

For anything else, [build your own node](../node-designer.md) or [install a community node](../community-nodes.md).

## Every action, A to Z

● marks the actions that also run in [Flowfile Lite](../../deployment/lite.md), the browser version. Lite adds two of its own, External Data and External Output.

| Action | What it does | Category | Lite |
|---|---|---|:--:|
| [Add record Id](transform.md#add-record-id) | Generate unique identifiers for each row | Transformations | ● |
| [API response](output.md#api-response) | Return this dataset as the body of an HTTP API endpoint | Output | |
| [Apply Model](ml.md#apply-model) | Score data with a trained model | Machine Learning | |
| [Buffer](spatial.md#buffer) | Draw an area around every shape at a set distance | Spatial | |
| [Build shapes](spatial.md#build-shapes) | Turn the points of several rows into a polygon or a line per group | Spatial | |
| [Count records](aggregate.md#count-records) | Calculate the total number of rows | Aggregations | ● |
| [Create points](spatial.md#create-points) | Turn longitude and latitude columns into a point per row | Spatial | |
| [Cross join](combine.md#cross-join) | Create all possible combinations between two datasets | Combine | ● |
| [Data cleansing](transform.md#data-cleansing) | Fix nulls, whitespace, unwanted characters and casing in one step | Transformations | |
| [Distance](spatial.md#distance) | Measure the distance between two shapes in the same row | Spatial | |
| [Drop duplicates](transform.md#drop-duplicates) | Remove duplicate rows based on selected columns | Transformations | ● |
| [Evaluate Model](ml.md#evaluate-model) | Compare actual vs predicted columns and compute quality metrics | Machine Learning | |
| [Explode hierarchy](combine.md#explode-hierarchy) | Explode a bill of materials or chart of accounts to every level; quantities multiply along each path | Combine | |
| [Explore data](output.md#explore-data) | Interactive data exploration and analysis | Output | ● |
| [Filter data](transform.md#filter-data) | Keep only rows that match your conditions | Transformations | ● |
| [Find nearest](spatial.md#find-nearest) | Find the closest rows of a second dataset for every row of the first | Spatial | |
| [Flow Input](input.md#flow-input) | Named entry point for data when this flow runs inside another flow | Input | |
| [Flow Output](output.md#flow-output) | Named exit point exposing this dataset when the flow runs inside another flow | Output | |
| [Formula](transform.md#formula) | Create or modify columns using custom expressions | Transformations | ● |
| [Fuzzy match](combine.md#fuzzy-match) | Join datasets based on similar values instead of exact matches | Combine | |
| [Gate](combine.md#gate) | Pass data through only when a condition holds; otherwise skip what follows | Combine | |
| [Generalize](spatial.md#generalize) | Draw lines and polygons with fewer points | Spatial | |
| [Google Analytics](input.md#google-analytics-reader) | Load reports from a Google Analytics 4 property | Input | |
| [Graph solver](combine.md#graph-solver) | Group related records in graph-structured data | Combine | |
| [Group by](aggregate.md#group-by) | Aggregate data by grouping and calculating statistics | Aggregations | ● |
| [Join](combine.md#join) | Merge two datasets based on matching column values | Combine | ● |
| [Kafka Source](input.md#kafka-source) | Read data from a Kafka or Redpanda topic | Input | |
| [List files](input.md#list-files) | List a folder's contents as a table | Input | |
| [Make grid](spatial.md#make-grid) | Lay a grid of square cells over shapes, one row per cell | Spatial | |
| [Manual input](input.md#manual-input) | Create data directly | Input | ● |
| [Multi-field formula](transform.md#multi-field-formula) | Apply one expression to many columns at once | Transformations | |
| [Pivot data](aggregate.md#pivot-data) | Convert data from long format to wide format | Aggregations | ● |
| [Polars code](transform.md#polars-code) | Write custom Polars DataFrame transformations | Transformations | ● |
| [Python Script](transform.md#python-script) | Execute Python code on an isolated kernel container | Transformations | |
| [Random Split](ml.md#random-split) | Randomly partition rows into named groups (e.g. train/test) | Machine Learning | |
| [Read data](input.md#read-data) | Load data from CSV, Excel, Parquet and other files | Input | ● |
| [Read from Catalog](input.md#catalog-reader) | Read a table from the data catalog | Input | ● |
| [Read from cloud provider](input.md#cloud-storage-reader) | Read data from AWS S3 and other cloud storage | Input | |
| [Read from Database](input.md#database-reader) | Load data from database tables or queries | Input | |
| [Rename columns](transform.md#rename-columns) | Bulk-rename columns by prefix, suffix, or a formula | Transformations | ● |
| [REST API](input.md#rest-api-reader) | Read JSON data from a REST API with auth and pagination | Input | |
| [Run Flow](combine.md#run-flow) | Execute a flow from the catalog, mapping data and parameters into it | Combine | |
| [Select data](transform.md#select-data) | Choose, rename, and reorder columns to keep | Transformations | ● |
| [Sort data](transform.md#sort-data) | Order your data by one or more columns | Transformations | ● |
| [Spatial info](spatial.md#spatial-info) | Measure a shape: area, length, centroid, bounding box, point count | Spatial | |
| [Spatial match](spatial.md#spatial-match) | Match two datasets on how their shapes relate, such as points inside areas | Spatial | |
| [Spatial process](spatial.md#spatial-process) | Combine, intersect or cut the polygons in two columns, row by row | Spatial | |
| [SQL Query](transform.md#sql-query) | Write SQL queries against connected data sources | Transformations | |
| [Take Sample](transform.md#take-sample) | Work with a subset of your data | Transformations | ● |
| [Text to rows](transform.md#text-to-rows) | Split text into multiple rows based on a delimiter | Transformations | |
| [Train Model](ml.md#train-model) | Fit a regression or classification model | Machine Learning | |
| [Union data](combine.md#union-data) | Stack multiple datasets by combining rows | Combine | ● |
| [Unpivot data](aggregate.md#unpivot-data) | Transform data from wide format to long format | Aggregations | ● |
| [Wait For](combine.md#wait-for) | Pass the left input through; the right input only enforces ordering | Combine | |
| [Window functions](aggregate.md#window-functions) | Rolling, cumulative, rank, tile and partition-aggregate calculations | Aggregations | |
| [Write data](output.md#write-data) | Save your data as CSV, Excel, Parquet and other files | Output | ● |
| [Write to Catalog](output.md#catalog-writer) | Save data as a table in the data catalog | Output | ● |
| [Write to cloud provider](output.md#cloud-storage-writer) | Save data to AWS S3 and other cloud storage | Output | |
| [Write to Database](output.md#database-writer) | Save data to database tables | Output | |

## How a node works

- **Handles.** Inputs are on the left, outputs on the right. How many there are depends on the action.
- **Settings** open in the panel on the right when you click the node.
- **Columns** are known as soon as the node is configured, before the flow runs. The rows appear after a run.

[Building Flows](../building-flows.md) covers the canvas. The same actions are [available from Python](../../python-api/index.md).
