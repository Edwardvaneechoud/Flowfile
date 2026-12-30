import type {
  FileColumn,
  NodeBase,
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
