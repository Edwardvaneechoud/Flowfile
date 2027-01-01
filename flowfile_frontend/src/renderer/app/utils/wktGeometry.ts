// WKT text to GeoJSON geometry, for drawing. Pure; anything it cannot read in full is null.
import type { Geometry, Position } from "geojson";

const TOKEN = /\s*([A-Za-z]+|\(|\)|,|[-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)/y;

class Reader {
  private tokens: string[] = [];
  private at = 0;

  constructor(text: string) {
    TOKEN.lastIndex = 0;
    let end = 0;
    for (let match = TOKEN.exec(text); match; match = TOKEN.exec(text)) {
      this.tokens.push(match[1]);
      end = TOKEN.lastIndex;
    }
    if (text.slice(end).trim() !== "") throw new Error("unreadable");
  }

  peek(): string | undefined {
    return this.tokens[this.at];
  }

  next(): string {
    const token = this.tokens[this.at++];
    if (token === undefined) throw new Error("ended early");
    return token;
  }

  take(expected: string): void {
    if (this.next() !== expected) throw new Error(`expected ${expected}`);
  }

  done(): boolean {
    return this.at >= this.tokens.length;
  }

  /** Each `item` between one pair of parentheses, separated by commas. */
  list<T>(item: () => T): T[] {
    this.take("(");
    const items = [item()];
    while (this.peek() === ",") {
      this.next();
      items.push(item());
    }
    this.take(")");
    return items;
  }

  /** The first two numbers of a coordinate; a Z or M after them is read past. */
  position = (): Position => {
    const numbers: number[] = [];
    while (this.peek() !== undefined && this.peek() !== "," && this.peek() !== ")") {
      const value = Number(this.next());
      if (!Number.isFinite(value)) throw new Error("not a number");
      numbers.push(value);
    }
    if (numbers.length < 2) throw new Error("a coordinate needs two numbers");
    return [numbers[0], numbers[1]];
  };

  line = (): Position[] => this.list(this.position);
  rings = (): Position[][] => this.list(this.line);
  /** A point of a MULTIPOINT, written with or without its own parentheses. */
  loosePosition = (): Position =>
    this.peek() === "(" ? this.list(this.position)[0] : this.position();
}

const DIMENSIONS = new Set(["Z", "M", "ZM"]);

const geometry = (reader: Reader): Geometry | null => {
  const kind = reader.next().toUpperCase();
  if (DIMENSIONS.has((reader.peek() ?? "").toUpperCase())) reader.next();
  if ((reader.peek() ?? "").toUpperCase() === "EMPTY") {
    reader.next();
    return null;
  }
  switch (kind) {
    case "POINT":
      return { type: "Point", coordinates: reader.list(reader.position)[0] };
    case "LINESTRING":
      return { type: "LineString", coordinates: reader.line() };
    case "POLYGON":
      return { type: "Polygon", coordinates: reader.rings() };
    case "MULTIPOINT":
      return { type: "MultiPoint", coordinates: reader.list(reader.loosePosition) };
    case "MULTILINESTRING":
      return { type: "MultiLineString", coordinates: reader.rings() };
    case "MULTIPOLYGON":
      return { type: "MultiPolygon", coordinates: reader.list(reader.rings) };
    case "GEOMETRYCOLLECTION": {
      const parts = reader.list(() => geometry(reader)).filter((part) => part !== null);
      return parts.length ? { type: "GeometryCollection", geometries: parts } : null;
    }
    default:
      throw new Error(`unknown geometry ${kind}`);
  }
};

/** The geometry a WKT string holds; null for EMPTY and for text that is not WKT in full. */
export const wktToGeoJson = (text: unknown): Geometry | null => {
  if (typeof text !== "string" || text.trim() === "") return null;
  try {
    const reader = new Reader(text);
    const parsed = geometry(reader);
    return reader.done() ? parsed : null;
  } catch {
    return null;
  }
};

/** Every coordinate of a geometry, in the order written. */
export const positionsOf = (shape: Geometry): Position[] => {
  switch (shape.type) {
    case "Point":
      return [shape.coordinates];
    case "MultiPoint":
    case "LineString":
      return shape.coordinates;
    case "MultiLineString":
    case "Polygon":
      return shape.coordinates.flat();
    case "MultiPolygon":
      return shape.coordinates.flat(2);
    case "GeometryCollection":
      return shape.geometries.flatMap(positionsOf);
  }
};
