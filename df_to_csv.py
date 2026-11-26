#!/usr/bin/env python3
import csv
import io
import json
import sys
from html.parser import HTMLParser


class TableParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.in_table = False
        self.in_thead = False
        self.in_cell = False
        self.thead_rows = []
        self.body_rows = []
        self.cur_row = []
        self.cur_cell = []
        self.cur_colspan = 1

    def handle_starttag(self, tag, attrs):
        attrs_dict = dict(attrs)
        if tag == "table":
            self.in_table = True
        elif not self.in_table:
            return
        elif tag == "thead":
            self.in_thead = True
        elif tag == "tr":
            self.cur_row = []
        elif tag in ("th", "td"):
            self.in_cell = True
            self.cur_cell = []
            self.cur_colspan = int(attrs_dict.get("colspan", 1))

    def handle_data(self, data):
        if self.in_cell:
            self.cur_cell.append(data)

    def handle_endtag(self, tag):
        if tag == "table":
            self.in_table = False
        elif not self.in_table:
            return
        elif tag == "thead":
            self.in_thead = False
        elif tag in ("th", "td"):
            text = " ".join("".join(self.cur_cell).split())
            self.cur_row.extend([text] * self.cur_colspan)
            self.in_cell = False
        elif tag == "tr":
            if self.in_thead:
                self.thead_rows.append(self.cur_row)
            else:
                self.body_rows.append(self.cur_row)


def html_table_to_csv(html_str):
    p = TableParser()
    p.feed(html_str)
    if not p.thead_rows and not p.body_rows:
        return None

    rows = []
    if p.thead_rows:
        ncols = max(len(r) for r in p.thead_rows)
        # Flatten MultiIndex headers (e.g. "by_state.dead")
        header = []
        for col_idx in range(ncols):
            parts = []
            for r in p.thead_rows:
                val = r[col_idx] if col_idx < len(r) else ""
                if val and (not parts or parts[-1] != val):
                    parts.append(val)
            header.append(".".join(parts))
        rows.append(header)

    rows.extend(p.body_rows)

    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerows(rows)
    return buf.getvalue()


nb = json.load(sys.stdin)
for cell in nb.get("cells", []):
    if cell.get("cell_type") != "code":
        continue
    for out in cell.get("outputs", []):
        data = out.get("data", {})
        html = data.get("text/html")
        if html:
            html_str = "".join(html) if isinstance(html, list) else html
            if "<table" in html_str:
                csv_text = html_table_to_csv(html_str)
                if csv_text:
                    # Replace MIME bundle so Pandoc emits a clean ```csv block
                    out["data"] = {
                        "text/markdown": [f"```csv\n{csv_text}```\n"]
                    }

json.dump(nb, sys.stdout)