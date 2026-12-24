// Kernel management related TypeScript interfaces and types

export type KernelState = "creating" | "stopped" | "starting" | "idle" | "executing" | "error";

export type ImageFlavour = "base" | "ml" | "lite" | "notebook" | "custom";

export interface KernelFlavourMeta {
  value: ImageFlavour;
  label: string;
  description: string;
}

export const KERNEL_FLAVOURS: KernelFlavourMeta[] = [
  {
    value: "base",
    label: "Base",
    description: "Polars, PyArrow, NumPy. Best for plain data work.",
  },
  {
    value: "ml",
    label: "ML",
    description: "Base + scikit-learn, XGBoost, LightGBM, statsmodels.",
  },
  {
    value: "lite",
    label: "Lite",
    description:
      "Same image as Base, but only Polars and the artifact libraries are pinned — " +
      "numpy, pyarrow, fastapi and other transitives float. Best for installing large libraries " +
      "whose own dep trees need room to resolve. " +
      "flowfile_ctx is always available, regardless of flavour.",
  },
  {
    value: "notebook",
    label: "Notebook",
    description:
      "Lite plus this app's flowfile: runs the canvas notebook. Published per app version, " +
      "so an app update means a new image (restart the kernel to pull it).",
  },
  {
    value: "custom",
    label: "Custom image",
    description: "Use your own published Docker image URI.",
  },
];

export interface FlavourPackage {
  name: string;
  version: string;
}

export interface FlavourInfo {
  flavour: ImageFlavour;
  image: string | null;
  packages: FlavourPackage[];
}

export interface KernelConfig {
  id: string;
  name: string;
  packages: string[];
  cpu_cores: number;
  memory_gb: number;
  gpu: boolean;
  image_flavour: ImageFlavour;
  custom_image: string | null;
}

export interface KernelImageStatus {
  flavour: ImageFlavour;
  image: string;
  available: boolean;
  // Tag actually picked by the resolver when ``image`` itself isn't present
  // but a locally-built variant was found. Null = the registry default is in
  // use (or nothing is). Drives the "Found locally" info banner.
  resolved_image: string | null;
  // "pulling" while a background install is running, "error:<msg>" if the
  // last attempt failed, null otherwise.
  pull_state: string | null;
  // True when an older official version is installed locally and a newer one
  // (the `image` tag) is available to pull.
  update_available: boolean;
}

export interface DockerStatus {
  available: boolean;
  image_available: boolean;
  images: KernelImageStatus[];
  error: string | null;
}

export interface ResolvedPackage {
  name: string;
  version: string;
}

export interface KernelInfo {
  id: string;
  name: string;
  state: KernelState;
  container_id: string | null;
  port: number | null;
  packages: string[];
  resolved_packages: ResolvedPackage[];
  memory_gb: number;
  cpu_cores: number;
  gpu: boolean;
  image_flavour: ImageFlavour;
  custom_image: string | null;
  image: string | null;
  created_at: string;
  error_message: string | null;
  // The kernel's definition changed while it ran; it keeps what it runs on until it is stopped.
  restart_needed?: boolean;
  kernel_version: string | null;
}

// "unknown" = the image's contents can't be enumerated, so nothing is provably
// missing and nothing is provably present. It must never be presented as a match.
export type KernelMatchLevel = "full" | "unknown" | "partial" | "none";

// Where the backend's package inventory came from for this kernel.
export type KernelMatchBaseline = "manifest" | "declared" | "unknown";

export interface KernelMatch {
  kernel_id: string;
  kernel_name: string;
  state: KernelState;
  image_flavour: ImageFlavour;
  satisfied: string[];
  missing: string[];
  unverified: string[];
  // Deps we couldn't check at all — distinct from `unverified`, where the image
  // was enumerated and the package name was found.
  unknown: string[];
  invalid: string[];
  // spec -> human-readable reason ("installed 1.4.2", "version unknown", ...)
  details: Record<string, string>;
  level: KernelMatchLevel;
  baseline: KernelMatchBaseline;
}

// Prefill seed for kernel creation, derived by the backend from a node's deps.
export interface KernelSuggestion {
  config: KernelConfig;
}

export interface KernelMatchResponse {
  matches: KernelMatch[]; // sorted best-first by the backend
  suggestion: KernelSuggestion;
  docker_available: boolean;
}

export interface KernelMatchBatchSummary {
  level: KernelMatchLevel;
  best_kernel_id: string | null;
  best_kernel_name: string | null;
}

export interface KernelMatchBatchResponse {
  results: Record<string, KernelMatchBatchSummary>;
  docker_available: boolean;
}

export interface DisplayOutput {
  mime_type: string;
  data: string;
  title: string;
}

export interface ExecuteResult {
  success: boolean;
  output_paths: string[];
  artifacts_published: { name: string; type_name?: string; module?: string; size_bytes?: number }[];
  artifacts_deleted: string[];
  display_outputs: DisplayOutput[];
  stdout: string;
  stderr: string;
  error: string | null;
  execution_time_ms: number;
  // Namespace identity of the run; absent on kernel images older than 0.6.0.
  namespace_generation?: string | null;
  revision?: number | null;
  /** A failed canvas-notebook session cell's 1-based failing line; absent elsewhere. */
  line?: number | null;
}

export interface ExecuteCellRequest {
  node_id: number;
  code: string;
  flow_id: number;
}

export interface KernelMemoryInfo {
  used_bytes: number;
  limit_bytes: number;
  usage_percent: number;
}
