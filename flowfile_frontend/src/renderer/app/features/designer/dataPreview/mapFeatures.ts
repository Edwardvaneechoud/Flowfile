// Pure helpers behind the preview's map: rows from GET /node/map_rows to drawable shapes and the
// lines that say what is, and is not, on the map. No Vue, no Leaflet.
import type { Geometry } from "geojson";
import type { NodeMapRows } from "../../../types/node.types";
import { formatCellValue } from "../../../utils/cellFormat";
import { positionsOf, wktToGeoJson } from "../../../utils/wktGeometry";
import { formatCount } from "./columnQuality";

export const MAP_COLORS = ["#2563eb", "#e4572e", "#1f9d5c", "#9333ea", "#d97706", "#0891b2"];
export const MAX_HOVER_LINES = 8;
const MAX_HOVER_VALUE = 80;

export interface MapFeature {
  column: string;
  rowIndex: number;
  geometry: Geometry;
}

/** South-west and north-east corners, as [latitude, longitude] pairs. */
export type MapBounds = [[number, number], [number, number]];

export interface MapLayers {
  features: MapFeature[];
  bounds: MapBounds | null;
  /** Shapes drawn, per geometry column. */
  drawn: Record<string, number>;
  /** Shapes left out because a coordinate is not a longitude and latitude, per column. */
  offMap: Record<string, number>;
  /** Cells whose text could not be read as a geometry. */
  unreadable: number;
}

const onTheGlobe = ([lon, lat]: number[]): boolean => Math.abs(lon) <= 180 && Math.abs(lat) <= 90;

export function buildMapLayers(answer: Pick<NodeMapRows, "geometry_columns" | "rows">): MapLayers {
  const layers: MapLayers = { features: [], bounds: null, drawn: {}, offMap: {}, unreadable: 0 };
  let west = Infinity;
  let south = Infinity;
  let east = -Infinity;
  let north = -Infinity;
  for (const { name } of answer.geometry_columns) {
    layers.drawn[name] = 0;
    layers.offMap[name] = 0;
    answer.rows.forEach((row, rowIndex) => {
      const text = row[name];
      if (text === null || text === undefined || text === "") return;
      const geometry = wktToGeoJson(text);
      if (!geometry) {
        if (typeof text !== "string" || !/\bEMPTY\b/i.test(text)) layers.unreadable += 1;
        return;
      }
      const positions = positionsOf(geometry);
      if (!positions.every(onTheGlobe)) {
        layers.offMap[name] += 1;
        return;
      }
      for (const [lon, lat] of positions) {
        west = Math.min(west, lon);
        east = Math.max(east, lon);
        south = Math.min(south, lat);
        north = Math.max(north, lat);
      }
      layers.drawn[name] += 1;
      layers.features.push({ column: name, rowIndex, geometry });
    });
  }
  if (layers.features.length) {
    layers.bounds = [
      [south, west],
      [north, east],
    ];
  }
  return layers;
}

/** The row's other columns as name and value pairs for the hover, empty values left out. */
export function hoverLines(
  row: Record<string, unknown>,
  columns: string[],
  max = MAX_HOVER_LINES,
): Array<[string, string]> {
  const lines: Array<[string, string]> = [];
  for (const column of columns) {
    const value = formatCellValue(row[column]);
    if (value === "") continue;
    lines.push([
      column,
      value.length > MAX_HOVER_VALUE ? `${value.slice(0, MAX_HOVER_VALUE)}…` : value,
    ]);
    if (lines.length === max) break;
  }
  return lines;
}

const shapes = (count: number): string =>
  `${formatCount(count)} ${count === 1 ? "shape" : "shapes"}`;

/** One sentence for each thing a reader of the map should know, in the order they matter. */
export function mapNotes(answer: NodeMapRows, layers: MapLayers): string[] {
  const notes: string[] = [];
  if (answer.has_more) notes.push(`Showing the first ${formatCount(answer.limit)} rows.`);
  for (const column of answer.geometry_columns) {
    const off = layers.offMap[column.name] ?? 0;
    if (off > 0) {
      const one = off === 1;
      const why = column.crs
        ? `${one ? "has" : "have"} coordinates that are not a longitude and latitude`
        : `${one ? "is" : "are"} not in longitude and latitude and the column names no coordinate system`;
      notes.push(
        `${shapes(off)} in "${column.name}" ${why}, so ${one ? "it is" : "they are"} not drawn.`,
      );
    }
    if (column.boxed > 0) {
      const one = column.boxed === 1;
      notes.push(
        `${shapes(column.boxed)} in "${column.name}" ${one ? "has" : "have"} too many points to draw and ${one ? "is" : "are"} shown as a bounding box.`,
      );
    }
  }
  if (layers.unreadable > 0) notes.push(`${shapes(layers.unreadable)} could not be read.`);
  notes.push(...Object.values(answer.skipped));
  return notes;
}

/** What the map says when the request is refused: core's sentence for a 409 or 422, else null. */
export function mapRefusal(error: unknown): string | null {
  const response = (error as { response?: { status?: number; data?: { detail?: unknown } } })
    ?.response;
  if (response?.status !== 409 && response?.status !== 422) return null;
  return typeof response.data?.detail === "string" ? response.data.detail : null;
}
