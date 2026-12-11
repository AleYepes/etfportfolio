"""Convert .ipynb files to Markdown without executing them.

Usage:
  uv run python scripts/nb_to_md.py test_dalio_gauges.ipynb
  uv run python scripts/nb_to_md.py test_dalio_gauges.ipynb --csv-files
"""
import argparse
import csv
import io
from html.parser import HTMLParser
from pathlib import Path

from nbconvert import MarkdownExporter
from nbconvert.preprocessors import Preprocessor
from nbconvert.writers import FilesWriter
from traitlets import Bool
from traitlets.config import Config

CLEAN_MARKDOWN_TEMPLATE = r"""
{%- extends 'display_priority.j2' -%}

{%- block input -%}
{%- if cell.source.strip() -%}
{%- set lang = cell.metadata.get('magics_language') or (nb.metadata.get('language_info') or {}).get('name', '') -%}
```{{ lang }}
{{ cell.source.strip('\n') }}
```

{% endif -%}
{%- endblock input -%}

{%- block output scoped -%}
{%- set rendered = super().strip('\n') -%}
{%- if rendered -%}
{{ rendered }}

{% endif -%}
{%- endblock output -%}

{%- block stream scoped -%}
{%- if output.name != 'stdin' or resources.global_content_filter.include_output_stdin -%}
{%- set text = output.text | strip_ansi -%}
{%- if text.strip() -%}
{{ text.rstrip() }}
{%- endif -%}
{%- endif -%}
{%- endblock stream -%}

{%- block data_text scoped -%}
{%- set text = output.data['text/plain'] | strip_ansi -%}
{%- if text.strip() -%}
{{ text.rstrip() }}
{%- endif -%}
{%- endblock data_text -%}

{%- block error scoped -%}
{%- if output.traceback -%}
```
{% for line in output.traceback -%}
{{ line.rstrip() | strip_ansi }}
{% endfor -%}
```
{%- endif -%}
{%- endblock error -%}

{%- block data_markdown scoped -%}
{{ output.data['text/markdown'] | strip_files_prefix }}
{%- endblock data_markdown -%}

{%- block data_html scoped -%}
{{ output.data['text/html'] }}
{%- endblock data_html -%}

{%- block data_latex scoped -%}
{{ output.data['text/latex'] }}
{%- endblock data_latex -%}

{%- block data_svg scoped -%}
{%- if output.metadata.get('filenames', {}).get('image/svg+xml') -%}
![svg]({{ output.metadata.filenames['image/svg+xml'] | path2url }})
{%- else -%}
{{ output.data['image/svg+xml'] }}
{%- endif -%}
{%- endblock data_svg -%}

{%- block data_png scoped -%}
{%- if output.metadata.get('filenames', {}).get('image/png') -%}
![png]({{ output.metadata.filenames['image/png'] | path2url }})
{%- else -%}
![png](data:image/png;base64,{{ output.data['image/png'] }})
{%- endif -%}
{%- endblock data_png -%}

{%- block data_jpg scoped -%}
{%- if output.metadata.get('filenames', {}).get('image/jpeg') -%}
![jpeg]({{ output.metadata.filenames['image/jpeg'] | path2url }})
{%- else -%}
![jpeg](data:image/jpeg;base64,{{ output.data['image/jpeg'] }})
{%- endif -%}
{%- endblock data_jpg -%}

{%- block markdowncell scoped -%}
{%- set content = cell.source | strip_files_prefix -%}
{%- if content.strip() -%}
{{ content.strip('\n') }}

{% endif -%}
{%- endblock markdowncell -%}

{%- block rawcell scoped -%}
{%- if cell.source.strip() -%}
{{ cell.source.strip('\n') }}

{% endif -%}
{%- endblock rawcell -%}
""".lstrip()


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


def html_table_to_csv(html_str: str) -> str | None:
    p = TableParser()
    p.feed(html_str)
    if not p.thead_rows and not p.body_rows:
        return None

    rows = []
    if p.thead_rows:
        ncols = max(len(r) for r in p.thead_rows)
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


class DfToCsvPreprocessor(Preprocessor):
    write_csv_files = Bool(False).tag(config=True)

    def preprocess_cell(self, cell, resources, cell_index):
        if cell.cell_type != "code":
            return cell, resources

        for out_index, out in enumerate(cell.get("outputs", [])):
            data = out.get("data", {})
            html = data.get("text/html")
            if not html:
                continue

            html_str = "".join(html) if isinstance(html, list) else html
            if "<table" not in html_str:
                continue

            csv_text = html_table_to_csv(html_str)
            if not csv_text:
                continue

            if self.write_csv_files:
                files_dir = resources.get(
                    "output_files_dir",
                    f"{resources.get('unique_key', 'output')}_files",
                )
                rel_path = f"{files_dir}/table_{cell_index}_{out_index}.csv"
                resources.setdefault("outputs", {})[rel_path] = csv_text.encode("utf-8")
                out["data"] = {
                    "text/markdown": f"[{Path(rel_path).name}]({rel_path})"
                }
            else:
                out["data"] = {
                    "text/markdown": f"```csv\n{csv_text}```"
                }

        return cell, resources


def convert_notebook(nb_path: Path, csv_files: bool = False) -> Path:
    nb_path = nb_path.resolve()

    c = Config()
    c.CoalesceStreamsPreprocessor.enabled = True
    c.MarkdownExporter.preprocessors = [DfToCsvPreprocessor]
    c.DfToCsvPreprocessor.write_csv_files = csv_files
    exporter = MarkdownExporter(config=c, raw_template=CLEAN_MARKDOWN_TEMPLATE)

    # Setting these matches jupyter nbconvert's layout (<stem>.md + <stem>_files/)
    resources = {
        "unique_key": nb_path.stem,
        "output_files_dir": f"{nb_path.stem}_files",
    }
    body, resources = exporter.from_filename(str(nb_path), resources=resources)
    if body:
        body = body.rstrip("\n") + "\n"

    writer = FilesWriter(build_directory=str(nb_path.parent))
    writer.write(body, resources, notebook_name=nb_path.stem)
    return nb_path.with_suffix(".md")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Render .ipynb to Markdown with DataFrame tables as CSV."
    )
    parser.add_argument("notebooks", nargs="+", type=Path, help="Input .ipynb file(s)")
    parser.add_argument(
        "--csv-files",
        action="store_true",
        help="Write separate .csv files into <notebook>_files/ and link them, "
        "instead of embedding fenced ```csv blocks.",
    )
    args = parser.parse_args()

    for nb in args.notebooks:
        out_md = convert_notebook(nb, csv_files=args.csv_files)
        print(f"Wrote {out_md}")


if __name__ == "__main__":
    main()