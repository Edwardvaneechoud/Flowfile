import type {
  BuiltShape,
  FileColumn,
  NodeBase,
  SpatialAction,
  SpatialMeasure,
  SpatialRelation,
  SpatialUnit,
  TableExample,
} from "../../../../../types/node.types";
import { describeDataType, isGeometryColumn } from "../../../../../utils/geometry";

export interface GeoOption {
  value: string;
  /** What the select shows; the value itself when left out. */
  label?: string;
  description: string;
}

export const NO_GEOMETRY_HINT = "No geometry column in the input. Add one with Create points.";

/** What coordinate system units mean for a node that also takes them on longitude and latitude. */
export const DEGREES_CRS_HINT =
  "Measured flat, in the units of the coordinate system: degrees for longitude and latitude.";

export const DEFAULT_CRS = "EPSG:4326";

export const CRS_OPTIONS: readonly GeoOption[] = [
  { value: DEFAULT_CRS, description: "Longitude/latitude, WGS 84" },
  { value: "EPSG:3857", description: "Web Mercator, metres" },
  { value: "EPSG:28992", description: "Netherlands RD New, metres" },
  { value: "EPSG:27700", description: "British National Grid, metres" },
  { value: "EPSG:25832", description: "ETRS89 / UTM 32N, metres" },
];

export const DEFAULT_UNIT: SpatialUnit = "meters";

export const UNIT_OPTIONS: readonly (GeoOption & { value: SpatialUnit })[] = [
  { value: "meters", label: "Metres", description: "" },
  { value: "kilometers", label: "Kilometres", description: "1,000 metres" },
  { value: "miles", label: "Miles", description: "1,609.344 metres" },
  { value: "feet", label: "Feet", description: "0.3048 metres" },
  {
    value: "crs",
    label: "Coordinate system units",
    description: "Flat, in the system's own units",
  },
];

export const MEASURE_OPTIONS: readonly {
  value: SpatialMeasure;
  label: string;
  description: string;
}[] = [
  { value: "area", label: "Area", description: "the surface of a polygon" },
  { value: "length", label: "Length", description: "the length of a line, or a polygon's outline" },
  { value: "centroid", label: "Centroid", description: "the centre, as a point" },
  {
    value: "bounding_box",
    label: "Bounding box",
    description: "the smallest box around it, as a polygon",
  },
  { value: "point_count", label: "Point count", description: "how many points it is made of" },
];

export const RELATION_OPTIONS: readonly (GeoOption & { value: SpatialRelation })[] = [
  { value: "intersects", description: "They share at least one point" },
  { value: "contains", description: "The universe lies inside the target" },
  { value: "within", label: "is within", description: "The target lies inside the universe" },
  { value: "touches", description: "They share a border without overlapping" },
];

export const ACTION_OPTIONS: readonly (GeoOption & { value: SpatialAction })[] = [
  { value: "combine", label: "Combine", description: "The area of both polygons together" },
  { value: "intersection", label: "Intersection", description: "The area the two share" },
  {
    value: "inverse_intersection",
    label: "Inverse intersection",
    description: "The area only one of the two covers",
  },
  {
    value: "first_minus_second",
    label: "First without second",
    description: "The first polygon with the second cut out of it",
  },
  {
    value: "second_minus_first",
    label: "Second without first",
    description: "The second polygon with the first cut out of it",
  },
];

export const SHAPE_OPTIONS: readonly (GeoOption & { value: BuiltShape })[] = [
  {
    value: "convex_hull",
    label: "Convex hull",
    description: "The smallest polygon without dents around all points",
  },
  { value: "polygon", label: "Polygon", description: "An outline from point to point, in order" },
  { value: "line", label: "Line", description: "A line from point to point, in order" },
];

export const COVERAGE_OPTIONS: readonly (GeoOption & { value: "all" | "each" })[] = [
  {
    value: "all",
    label: "One grid for all shapes",
    description: "Fills the rectangle around all shapes together",
  },
  {
    value: "each",
    label: "One grid per shape",
    description: "Only the cells that cover a part of the shape",
  },
];

/** The description of the option a select has chosen, as a sentence for the hint below it. */
export const optionHint = (options: readonly GeoOption[], value: string): string => {
  const chosen = options.find((option) => option.value === value);
  return chosen ? `${chosen.description}.` : "";
};

type InputTable = TableExample | null | undefined;

const describeColumn = (column: FileColumn): GeoOption => ({
  value: column.name,
  description: describeDataType(column.data_type),
});

/** Every column of an input, by name alone while its types are not known. */
export const columnOptions = (input: InputTable): GeoOption[] =>
  input?.table_schema?.length
    ? input.table_schema.map(describeColumn)
    : (input?.columns ?? []).map((name) => ({ value: name, description: "" }));

export const geometryOptions = (input: InputTable): GeoOption[] =>
  (input?.table_schema ?? []).filter(isGeometryColumn).map(describeColumn);

/** Every column that holds plain values: what rows can be grouped or ordered by. */
export const valueOptions = (input: InputTable): GeoOption[] => {
  const geometries = new Set(geometryOptions(input).map((option) => option.value));
  return columnOptions(input).filter((option) => !geometries.has(option.value));
};

/** The geometry column a fresh node starts with: the only one there is, else none. */
export const onlyGeometryColumn = (input: InputTable): string => {
  const options = geometryOptions(input);
  return options.length === 1 ? options[0].value : "";
};

/** The columns Spatial info adds, named as core names them. */
export const measureColumns = (geometryColumn: string, measures: readonly SpatialMeasure[]) =>
  measures.map((measure) => ({
    name: `${geometryColumn}_${measure}`,
    description: MEASURE_OPTIONS.find((o) => o.value === measure)?.description ?? "",
  }));

/** What core wants for "no coordinate system": a cleared select yields `undefined` or `""`. */
export const normalizeCrs = (crs: string | null | undefined): string | null => crs?.trim() || null;

const isBlank = (value: unknown): boolean =>
  value === null || value === undefined || (typeof value === "string" && !value.trim());

/** Which required settings are still empty, as one sentence, or null when all are filled in. */
export const missingSettingsError = (
  nodeName: string,
  required: Record<string, unknown>,
): string | null => {
  const missing = Object.keys(required).filter((label) => isBlank(required[label]));
  if (!missing.length) return null;
  const last = missing.pop();
  const list = missing.length ? `${missing.join(", ")} and ${last}` : last;
  return `${nodeName} still needs ${list}.`;
};

/** The settings every fresh node shares. */
export const createNodeBase = (flowId: number, nodeId: number): NodeBase => ({
  flow_id: flowId,
  node_id: nodeId,
  pos_x: 0,
  pos_y: 0,
  cache_results: false,
  is_setup: false,
});
