// A staged step's settings in plain words: the short label the canvas would show above it, and its
// rules one per line.
import { plural } from "../../utils/text";

type Fields = Record<string, unknown>;

const record = (value: unknown): Fields =>
  value && typeof value === "object" && !Array.isArray(value) ? (value as Fields) : {};
const rows = (value: unknown): Fields[] => (Array.isArray(value) ? value.map(record) : []);
const text = (value: unknown): string => (typeof value === "string" ? value.trim() : "");
const names = (value: unknown): string[] =>
  Array.isArray(value) ? value.filter((v): v is string => typeof v === "string" && !!v) : [];

/** "a, b, c and 2 more". */
const listed = (items: string[], limit = 3): string =>
  items.length > limit
    ? `${items.slice(0, limit).join(", ")} and ${items.length - limit} more`
    : items.join(", ");

const short = (value: string, max = 60): string =>
  value.length > max ? `${value.slice(0, max - 1)}…` : value;

const fileName = (path: string): string => path.split(/[\\/]/).filter(Boolean).pop() ?? path;

const OPERATORS: Record<string, string> = {
  equals: "=",
  "==": "=",
  not_equals: "is not",
  "!=": "is not",
  "<>": "is not",
  greater_than: ">",
  greater_than_or_equals: ">=",
  less_than: "<",
  less_than_or_equals: "<=",
  contains: "contains",
  not_contains: "does not contain",
  starts_with: "starts with",
  ends_with: "ends with",
  in: "is one of",
  not_in: "is not one of",
};

const filterRule = (settings: Fields): string => {
  const input = record(settings.filter_input);
  const formula = text(input.advanced_filter);
  if (input.mode === "advanced" || (input.mode === undefined && formula)) return formula;
  const basic = record(input.basic_filter);
  const field = text(basic.field);
  if (!field) return "";
  const operator = text(basic.operator);
  if (operator === "is_null") return `${field} is empty`;
  if (operator === "is_not_null") return `${field} is not empty`;
  if (operator === "between") {
    return `${field} is between ${String(basic.value ?? "")} and ${String(basic.value2 ?? "")}`;
  }
  return `${field} ${OPERATORS[operator] ?? operator.replace(/_/g, " ")} ${String(basic.value ?? "")}`;
};

/** A formula node's entries; `function` is the field an older node holds its one entry in. */
const formulaEntries = (settings: Fields): { name: string; formula: string }[] => {
  const list = rows(settings.functions);
  const entries = list.length > 0 ? list : settings.function ? [record(settings.function)] : [];
  return entries.map((entry) => ({
    name: text(record(entry.field).name),
    formula: text(entry.function),
  }));
};

const descending = (how: unknown): boolean => /^desc/i.test(text(how));

const sortRules = (value: unknown): string[] =>
  rows(value).flatMap((by) =>
    text(by.column)
      ? [`${text(by.column)}, ${descending(by.how) ? "high to low" : "low to high"}`]
      : [],
  );

const joinKeys = (settings: Fields): string[] =>
  rows(record(settings.join_input).join_mapping).map((keys) => {
    const left = text(keys.left_col);
    const right = text(keys.right_col) || left;
    return left === right ? left : `${left} = ${right}`;
  });

const AGGREGATIONS: Record<string, string> = {
  mean: "average",
  n_unique: "number of different values",
  first: "first value",
  last: "last value",
  concat: "all values together",
};

const measure = (agg: string, column: string): string =>
  `${AGGREGATIONS[agg] ?? agg.replace(/_/g, " ")} of ${column}`;

const groupParts = (settings: Fields): { by: string[]; measures: string[]; named: string[] } => {
  const cols = rows(record(settings.groupby_input).agg_cols);
  const measures = cols.filter((col) => col.agg !== "groupby");
  const said = (col: Fields) => measure(text(col.agg), text(col.old_name));
  return {
    by: cols.filter((col) => col.agg === "groupby").map((col) => text(col.old_name)),
    measures: measures.map(said),
    named: measures.map((col) =>
      text(col.new_name) ? `${text(col.new_name)}: ${said(col)}` : said(col),
    ),
  };
};

const selectParts = (settings: Fields) => {
  const cols = rows(settings.select_input);
  const kept = cols.filter((col) => col.keep !== false);
  return {
    kept: kept.map((col) => text(col.new_name) || text(col.old_name)),
    renamed: kept.flatMap((col) =>
      text(col.new_name) && col.new_name !== col.old_name
        ? [`${text(col.old_name)} → ${text(col.new_name)}`]
        : [],
    ),
    dropped: cols.filter((col) => col.keep === false).map((col) => text(col.old_name)),
    retyped: kept.flatMap((col) =>
      col.data_type_change === true
        ? [`${text(col.new_name) || text(col.old_name)} to ${text(col.data_type)}`]
        : [],
    ),
  };
};

const CLEANSING: [string, string][] = [
  ["remove_null_rows", "remove empty rows"],
  ["remove_null_columns", "remove empty columns"],
  ["replace_nulls_with_blank", "missing text becomes blank"],
  ["replace_nulls_with_zero", "missing numbers become 0"],
  ["trim_whitespace", "trim spaces"],
  ["normalize_whitespace", "single spaces only"],
  ["remove_all_whitespace", "remove all spaces"],
  ["remove_letters", "remove letters"],
  ["remove_numbers", "remove digits"],
  ["remove_punctuation", "remove punctuation"],
];

const cleansingRules = (settings: Fields): string[] => {
  const input = record(settings.cleansing_input);
  const rules = CLEANSING.filter(([key]) => input[key] === true).map(([, said]) => said);
  const cased = text(input.case_mode);
  if (cased && cased !== "none") rules.push(cased);
  return rules;
};

const columnsOf = (input: Fields): string =>
  input.selection_mode === "list"
    ? listed(names(input.selected_columns))
    : input.selection_mode === "data_type"
      ? `${text(input.selected_data_type).toLowerCase()} columns`
      : "all columns";

const windowRules = (settings: Fields): string[] =>
  rows(record(settings.window_input).window_functions).map((fn) => {
    const said = text(fn.column)
      ? measure(text(fn.function), text(fn.column))
      : text(fn.function).replace(/_/g, " ");
    return `${text(fn.new_column_name)}: ${said}`;
  });

const catalogName = (input: Fields): string =>
  text(input.catalog_full_table_name) || text(input.catalog_table_name) || text(input.table_name);

/** The label the canvas would show for these settings, in words; null when they say nothing to show. */
const labelFrom = (nodeType: string, settings: Fields): string => {
  switch (nodeType) {
    case "read": {
      const file = record(settings.received_file);
      return fileName(text(file.path) || text(file.name)) || text(file.name);
    }
    case "output": {
      const output = record(settings.output_settings);
      return fileName(text(output.name) || text(output.path));
    }
    case "manual_input": {
      const cols = rows(record(settings.raw_data_format).columns).map((col) => text(col.name));
      return cols.length > 0 ? listed(cols, 5) : "";
    }
    case "catalog_reader":
      return catalogName(settings);
    case "catalog_writer":
      return catalogName(record(settings.catalog_write_settings));
    case "filter":
      return short(filterRule(settings), 80);
    case "formula": {
      const made = formulaEntries(settings).flatMap(({ name }) => (name ? [name] : []));
      return listed([...new Set(made)]);
    }
    case "multi_field_formula": {
      const input = record(settings.multi_field_formula_input);
      const formula = text(input.formula);
      return formula ? `${short(formula)} on ${columnsOf(input)}` : "";
    }
    case "sort": {
      const by = rows(settings.sort_input).flatMap((s) =>
        text(s.column) ? [`${text(s.column)}${descending(s.how) ? " (high to low)" : ""}`] : [],
      );
      return by.length > 0 ? `by ${listed(by)}` : "";
    }
    case "join":
    case "fuzzy_match": {
      const how = text(record(settings.join_input).how) || "inner";
      const keys = joinKeys(settings);
      const kind = nodeType === "join" ? `${how} join` : `${how} match`;
      return keys.length > 0 ? `${kind} on ${listed(keys)}` : kind;
    }
    case "group_by": {
      const { by, measures } = groupParts(settings);
      const parts = [by.length > 0 ? `by ${listed(by)}` : "", listed(measures)];
      return parts.filter(Boolean).join(": ");
    }
    case "select": {
      const { kept, renamed, dropped, retyped } = selectParts(settings);
      const parts = [
        renamed.length > 0 ? `rename ${listed(renamed)}` : "",
        dropped.length > 0 ? `drop ${listed(dropped)}` : "",
        retyped.length > 0 ? `change ${listed(retyped)}` : "",
      ].filter(Boolean);
      return parts.length > 0 ? parts.join("; ") : kept.length > 0 ? `keep ${listed(kept)}` : "";
    }
    case "unique": {
      const cols = names(record(settings.unique_input).columns);
      return cols.length > 0 ? `one row per ${listed(cols)}` : "no repeated rows";
    }
    case "pivot": {
      const input = record(settings.pivot_input);
      if (!text(input.pivot_column)) return "";
      return `${text(input.value_col)} per ${text(input.pivot_column)}`;
    }
    case "unpivot": {
      const cols = names(record(settings.unpivot_input).value_columns);
      return cols.length > 0 ? listed(cols) : "";
    }
    case "sample":
      if (settings.sample_method === "random_fraction") {
        return `${String(settings.fraction)}% of the rows, at random`;
      }
      return typeof settings.sample_size === "number"
        ? `${settings.sample_method === "random" ? "" : "first "}${plural(settings.sample_size, "row")}${
            settings.sample_method === "random" ? ", at random" : ""
          }`
        : "";
    case "record_id":
      return text(record(settings.record_id_input).output_column_name);
    case "text_to_rows":
      return text(record(settings.text_to_rows_input).column_to_split);
    case "window_functions":
      return listed(
        rows(record(settings.window_input).window_functions).map((fn) => text(fn.new_column_name)),
      );
    case "data_cleansing": {
      const rules = cleansingRules(settings);
      return rules.length > 0
        ? `${listed(rules)} on ${columnsOf(record(settings.cleansing_input))}`
        : "";
    }
    default:
      return "";
  }
};

/** What a step is called after its type's name: its own description, else its settings in a few words. */
export function stepLabel(
  nodeType: string,
  settings: Record<string, unknown> | null | undefined,
): string | null {
  const fields = record(settings);
  return text(fields.description) || labelFrom(nodeType, fields) || null;
}

/** A step's rules in full, one per line; empty for a type whose settings are not told in words. */
export function stepRules(
  nodeType: string,
  settings: Record<string, unknown> | null | undefined,
): string[] {
  const fields = record(settings);
  const lines = (): string[] => {
    switch (nodeType) {
      case "read": {
        const file = record(fields.received_file);
        return [text(file.path) || text(file.name)];
      }
      case "filter":
        return filterRule(fields) ? [`Keeps rows where ${filterRule(fields)}`] : [];
      case "formula":
        return formulaEntries(fields).map(({ name, formula }) =>
          name ? `${name} = ${formula}` : formula,
        );
      case "multi_field_formula": {
        const input = record(fields.multi_field_formula_input);
        return text(input.formula) ? [`${text(input.formula)} on ${columnsOf(input)}`] : [];
      }
      case "sort":
        return sortRules(fields.sort_input);
      case "join":
      case "fuzzy_match":
        return [labelFrom(nodeType, fields)];
      case "group_by": {
        const { by, named } = groupParts(fields);
        return [by.length > 0 ? `One row per ${by.join(", ")}` : "One row", ...named];
      }
      case "select": {
        const { renamed, dropped, retyped, kept } = selectParts(fields);
        const changes = [
          ...renamed.map((line) => `Renames ${line}`),
          ...(dropped.length > 0 ? [`Drops ${dropped.join(", ")}`] : []),
          ...retyped.map((line) => `Changes ${line}`),
        ];
        return changes.length > 0 ? changes : kept.length > 0 ? [`Keeps ${kept.join(", ")}`] : [];
      }
      case "unique": {
        const input = record(fields.unique_input);
        const keeps: Record<string, string> = {
          first: "Keeps the first row of each",
          last: "Keeps the last row of each",
          any: "Keeps one row of each, whichever comes",
          none: "Drops every row that repeats",
        };
        return [labelFrom(nodeType, fields), keeps[text(input.strategy)] ?? ""];
      }
      case "pivot": {
        const input = record(fields.pivot_input);
        const index = names(input.index_columns);
        return [
          index.length > 0 ? `One row per ${index.join(", ")}` : "",
          text(input.pivot_column) ? `One column per ${text(input.pivot_column)}` : "",
          ...names(input.aggregations).map(
            (agg) => `Cells: ${measure(agg, text(input.value_col))}`,
          ),
        ];
      }
      case "unpivot": {
        const input = record(fields.unpivot_input);
        const kept = names(input.index_columns);
        const turned = names(input.value_columns);
        return [
          turned.length > 0 ? `Turns into rows: ${turned.join(", ")}` : "",
          kept.length > 0 ? `Keeps ${kept.join(", ")}` : "",
        ];
      }
      case "window_functions": {
        const by = names(record(fields.window_input).partition_by);
        const order = sortRules(record(fields.window_input).order_by);
        return [
          ...windowRules(fields),
          by.length > 0 ? `Per ${by.join(", ")}` : "",
          order.length > 0 ? `In order of ${order.join("; ")}` : "",
        ];
      }
      case "data_cleansing": {
        const on = columnsOf(record(fields.cleansing_input));
        return cleansingRules(fields).map((rule) => `${rule} (${on})`);
      }
      default:
        return [labelFrom(nodeType, fields)];
    }
  };
  return lines().filter(Boolean);
}

const LAYOUT_KEYS = new Set([
  "pos_x",
  "pos_y",
  "group_id",
  "node_id",
  "flow_id",
  "user_id",
  "is_setup",
  "depending_on_id",
  "depending_on_ids",
]);

/** What a change to an existing step changes: "Settings changed", "Description changed", "Moved on the canvas". */
export function changeText(
  before: Record<string, unknown> | null | undefined,
  after: Record<string, unknown> | null | undefined,
): string {
  const old = record(before);
  const now = record(after);
  const changed = [...new Set([...Object.keys(old), ...Object.keys(now)])].filter(
    (key) => JSON.stringify(old[key] ?? null) !== JSON.stringify(now[key] ?? null),
  );
  if (changed.length === 0 || changed.some((key) => !LAYOUT_KEYS.has(key) && key !== "description"))
    return "Settings changed";
  return changed.includes("description") ? "Description changed" : "Moved on the canvas";
}
