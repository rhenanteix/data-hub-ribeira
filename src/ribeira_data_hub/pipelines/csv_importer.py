import csv
import io


def detect_delimiter(sample: str) -> str:
    candidates = [",", ";", "\t", "|"]
    counts = {d: sample.count(d) for d in candidates}
    return max(counts, key=counts.get) if max(counts.values()) > 0 else ","


def normalize_header(name: str) -> str:
    return name.strip().lower().replace(" ", "_").replace("-", "_")


def parse_csv(content: str, delimiter: str | None = None, encoding: str = "utf-8"):
    text = content.lstrip("\ufeff") if encoding.startswith("utf-8") else content
    if delimiter is None:
        delimiter = detect_delimiter(text[:2000])
    reader = csv.DictReader(io.StringIO(text), delimiter=delimiter)
    rows = []
    for row in reader:
        rows.append({normalize_header(k): v for k, v in row.items() if k is not None})
    return rows, delimiter
