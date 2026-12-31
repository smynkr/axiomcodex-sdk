# axiomcodex

Clean public U.S. datasets from Python, and a checker that tells you which counties a join would lose.

- **488 public datasets**, including CDC PLACES and SVI, Census, USDA, EPA, EIA, IRS and USGS. Each one is pinned to an exact version and checked by SHA-256 when it is read.
- **County join checks without downloading anything.** Connecticut, Alaska and other places have changed their county codes, so a plain join can drop a whole state without an error.
- **An MCP server** that lets an AI assistant search, query and cite the same data on your computer.

```bash
pip install axiomcodex          # Python only
pip install "axiomcodex[mcp]"   # with the MCP server
```

Python 3.11 or later and DuckDB 2.0.1 or later. Earlier DuckDB versions can run code hidden in a crafted Parquet file ([CVE-2026-111497](https://nvd.nist.gov/vuln/detail/CVE-2026-111497)). Tested on macOS and Linux.

## Check a county join

```python
import axiomcodex as axc

report = axc.check_county_join("cdc-svi-counties-2020", "cdc-svi-counties-2022")
print(report.matched, report.left_only, report.right_only)   # 3135 8 9
print(report.reasons[0]["explanation"])
# Connecticut's 8 counties were replaced by 9 planning regions (2022)
print(report.reasons[0]["fix"])
```

Check your own file the same way. Pass its county codes as 5-digit text:

```python
report = axc.check_county_join(["01001", "09001", "02261"], "cdc-svi-counties-2022")
for county in report.lost[:3]:
    print(county["side"], county["county_fips"], county["name"], county["reason"])
```

This compares county codes only. A matching code does not prove that both sides cover the same year or the same boundaries.

## Find and load data

```python
for dataset in axc.discover("diabetes county"):
    print(dataset["catalog_id"], dataset["rows"])

info = axc.describe("cdc-svi-counties-2022")
print(info["source"]["attribution"])
print(info["columns"][18])

with axc.load("cdc-svi-counties-2022", fetch=True) as svi:
    print(svi.query(["county_name", "rpl_themes_overall"], geography="01001")["rows"])
    table = svi.relation          # a lazy DuckDB relation over every row
    print(table.count("*").fetchall())
```

Nothing is downloaded unless you pass `fetch=True`. Files are kept in your user cache directory. Set `AXIOMCODEX_CACHE` or pass `cache=` to change that.

The catalog is a snapshot. A newer package version brings newer data; an installed version always returns the same data.

## MCP server

Install [uv](https://docs.astral.sh/uv/), then add this to your client's MCP configuration:

```json
{
  "mcpServers": {
    "axiomcodex": {
      "command": "uvx",
      "args": ["--from", "axiomcodex[mcp]", "axiomcodex-mcp", "--fetch"]
    }
  }
}
```

`--fetch` lets the server download the public files it needs from Hugging Face. Without it, the server reads only files you have already cached.

The assistant can search the catalog, read column definitions, check a county join, run bounded queries (up to 12 columns and 50 rows) and convert geography codes. It cannot run its own SQL, open other files or upload anything. Results are limited to 32 KiB and 60 calls a minute.

## Geography conversion

```python
axc.convert("tract-county", "tract_geoid,geography_vintage\n01001020100,2020")
axc.convert("point-h3", "latitude,longitude\n47.6062,-122.3321")
```

These two conversions work on their own. The others need reference files that are not included in this package.

## Problems and changes

Report problems in [Issues](https://github.com/smynkr/axiomcodex-sdk/issues). This repository is published from the main Axiom Codex source, so accepted changes are made there first and arrive here with the next version.

## Licenses

The code is licensed under [Apache-2.0](LICENSE). **The datasets are not covered by that license.** Each keeps the terms of its original publisher. Read `describe(...)["source"]` and `describe(...)["license_urls"]`, and keep the attribution when you reuse the data. No agency endorses this project.
