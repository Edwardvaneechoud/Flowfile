import axios from "../services/axios.config";

const API_BASE = "/file_manager";

export interface UploadResponse {
  filename: string;
  filepath: string;
  size: number;
}

export interface UploadLimits {
  max_file_size_bytes: number;
  allowed_extensions: string[];
}

export const FALLBACK_UPLOAD_LIMITS: UploadLimits = {
  max_file_size_bytes: 500 * 1024 * 1024,
  allowed_extensions: [
    "arrow",
    "arrows",
    "avro",
    "csv",
    "csv.gz",
    "feather",
    "ipc",
    "json",
    "jsonl",
    "jsonl.gz",
    "ndjson",
    "ndjson.gz",
    "parquet",
    "tsv",
    "tsv.gz",
    "txt",
    "txt.gz",
    "xls",
    "xlsx",
    "yxdb",
  ],
};

let limitsPromise: Promise<UploadLimits> | null = null;

export class FileManagerApi {
  static getLimits(): Promise<UploadLimits> {
    limitsPromise ??= axios
      .get<UploadLimits>(`${API_BASE}/limits`)
      .then((response) => response.data)
      .catch(() => FALLBACK_UPLOAD_LIMITS);
    return limitsPromise;
  }

  static async uploadFile(
    file: File,
    onProgress?: (percent: number) => void,
    opts?: { unique?: boolean; signal?: AbortSignal; directory?: string; replace?: boolean },
  ): Promise<UploadResponse> {
    const formData = new FormData();
    formData.append("file", file);
    const response = await axios.post<UploadResponse>(`${API_BASE}/upload`, formData, {
      headers: { "Content-Type": "multipart/form-data" },
      params: {
        unique: opts?.unique ? true : undefined,
        directory: opts?.directory,
        replace: opts?.replace ? true : undefined,
      },
      signal: opts?.signal,
      onUploadProgress: (e) => {
        if (onProgress && e.total) {
          onProgress(Math.round((e.loaded * 100) / e.total));
        }
      },
    });
    return response.data;
  }
}
