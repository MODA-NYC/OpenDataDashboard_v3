# NYC Open Data Dashboard

## Repository Overview

This repository contains the full pipeline for updating and maintaining [NYC Open Data Dashboard](https://www.nyc.gov/opendata/open-data-dashboard) (requires permissions).

Files in this repository:

> `dashboard_prod.py` - main script, building five tables from public NYC Open Data records. 

> `dashboard_dev.py` - a copy of the main script for testing.

> `credentials.py` - supplemental module, called within main script. Contains helper functions to call Socrata and Google Sheets APIs. Does not contain any actual credentials. All credentials are stored as GitHub secrets.

> `pyproject.toml` - defines the project's Python version requirements and dependencies, managed with `uv`.

> `uv.lock` - locks dependency versions to ensure reproducible environments across local development and GitHub Actions.

> `.github/workflows/dashboard.yml` - GitHub Actions workflow file to run `dashboard_prod.py` on push, hourly and on manual dispatch. The development script is currently not scheduled. 

## Technical Requirements

#### Infrastructure 

All of the metrics derived in [data processing pipeline](https://github.com/MODA-NYC/OpenDataDashboard_v3/blob/master/dashboard_prod.py) are written in Python. The pipeline relies on `uv` to handle Python depdendencies and execute code across local development and automated runs on GitHub Actions. To execute code locally, [install `uv`](https://docs.astral.sh/uv/getting-started/installation/) and run these commands from the repository root:

```sh
uv sync --locked --python 3.13
uv run --locked python dashboard_prod.py
```

Currently, all live updates are performed using a [GitHub-hosted runner](https://docs.github.com/en/actions/using-github-hosted-runners/about-github-hosted-runners). [GitHub Actions](https://docs.github.com/en/actions) allow users to automate, customize, and execute workflows within a repository. There is no need to have access to special hardware or cloud infrastructure outside GitHub. This is accomplished by setting up an automated execution workflow under [`.github/workflows/dashboard.yml`](https://github.com/MODA-NYC/OpenDataDashboard_v3/blob/master/.github/workflows/dashboard.yml). 

## Sources and metrics

All metrics in the dashboard are derived from two public datasets available on [Open Data NYC](https://opendata.cityofnewyork.us/data/):

1. [Published Data Asset Inventory](https://data.cityofnewyork.us/d/5tqd-u88y): counts published datasets, filters and maps, excluding derived views when their parent is already considered. 
2. [NYC Open Data Release Tracker](https://data.cityofnewyork.us/City-Government/NYC-Open-Data-Release-Tracker/qj2z-ibhs): use the latest plan date to identify plans due in the past 365 days. Releases less than 14 days late count as on time. Due plans still scheduled for release count as overdue. 

The script needs network access to NYC Open Data. Each run creates the following outputs as standalone .csv files and as an integrated JSON snapshot used to serve data to the dashboard: 

| File | Contents |
| --- | --- |
| `citywide` | Citywide dataset and row counts, freshness, release compliance and overdue releases |
| `agency` | The same metrics grouped by agency |
| `datasets` | Published datasets plus eligible plans without a published match |
| `not_released` | Due plans still scheduled for release |
| `dates` | Dashboard run date and the two source update dates |

