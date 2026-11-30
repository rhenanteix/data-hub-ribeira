import csv
import io


def parse_csv(content: str, delimiter: str = ","):
    reader = csv.DictReader(io.StringIO(content), delimiter=delimiter)
    return [row for row in reader]
