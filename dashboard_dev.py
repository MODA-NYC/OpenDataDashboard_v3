"""Build NYC Open Data dashboard CSVs and a JSON snapshot from public data.

Metrics: quantities, freshness, release compliance
"""

import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import requests

logger = logging.getLogger(__name__)


SOCRATA_URL = "https://data.cityofnewyork.us/resource/"

INVENTORY_UID = "5tqd-u88y"
TRACKER_UID = "qj2z-ibhs"

FRESHNESS_COLS = [
    "datasetinformation_agency",
    "uid",
    "update_updatefrequency",
    "last_data_updated_date",
]

UPDATE_THRESHOLDS = {
    "Daily": pd.Timedelta("25 hours"),
    "Every weekday": pd.Timedelta("2 days"),
    "Weekly": pd.Timedelta("7 days"),
    "Every 2 weeks": pd.Timedelta("14 days"),
    "Monthly": pd.Timedelta("31 days"),
    "Every 2 months": pd.Timedelta("62 days"),
    "Quarterly": pd.Timedelta("92 days"),
    "Every 4 months": pd.Timedelta("122 days"),
    "Every 6 months": pd.Timedelta("182 days"),
    "Annually": pd.Timedelta("366 days"),
    "Every 2 years": pd.Timedelta("731 days"),
    "Every 3 years": pd.Timedelta("1096 days"),
    "Every 4 years": pd.Timedelta("1461 days"),
    "Every 5 years": pd.Timedelta("1827 days"),
    "Every 10 years": pd.Timedelta("3652 days"),
    "2 to 4 times per year": pd.Timedelta("182 days"),
    "Several times per day": pd.Timedelta("25 hours"),
    "Hourly": pd.Timedelta("25 hours"),
    "Triannually": pd.Timedelta("182 days"),
    "Biannually": pd.Timedelta("366 days"),
    "Bimonthly": pd.Timedelta("62 days"),
}

TRACKER_COLS = [
    "uid",
    "agency",
    "dataset",
    "dataset_description",
    "latest_plan_date",
    "release_status",
    "release_date",
    "within_grace_period",
    "within_grace_period_num",
    "url",
]

CSV_FILENAMES = {
    "citywide": "citywide.csv",
    "agency": "agency.csv",
    "datasets": "datasets.csv",
    "dates": "dates.csv",
    "not_released": "not_released.csv",
}


def fetch_socrata_dataset(uid, limit=100000, bypass_proxy=False):
    """Fetch rows for a Socrata dataset UID in one request.

    Set `bypass_proxy` to ignore environment settings.
    """

    session = requests.Session()
    if bypass_proxy:
        session.trust_env = False
    response = session.get(
        f"{SOCRATA_URL}{uid}.json", params={"$limit": limit}, timeout=30
    )
    response.raise_for_status()
    return pd.DataFrame(response.json())


def build_update_dates(inventory):
    """Combine today's dashboard date with source update dates from the raw inventory."""

    source_labels = {
        INVENTORY_UID: "2. Published Asset Inventory",
        TRACKER_UID: "3. Open Plan Tracker",
    }
    source_dates = inventory.loc[
        inventory["uid"].isin(source_labels), ["uid", "last_data_updated_date"]
    ].copy()
    source_dates["Source"] = source_dates["uid"].map(source_labels)
    source_dates["Updated on"] = pd.to_datetime(
        source_dates["last_data_updated_date"], errors="coerce"
    )

    dashboard_date = pd.DataFrame(
        [{"Source": "1. Dashboard", "Updated on": pd.Timestamp.today().normalize()}]
    )
    return pd.concat(
        [dashboard_date, source_dates[["Source", "Updated on"]]], ignore_index=True
    )


def prepare_published_datasets(inventory, included_types=("dataset", "filter", "map")):
    """
    Select and clean the inventory records counted as published datasets.
    Include only the specified asset types and exclude derived views when their parent is also eligible.
    """
    candidates = inventory[inventory["type"].isin(included_types)]
    parent_uids = candidates.loc[candidates["derived_view"].eq(True), "parent_uid"]
    published_parent_uids = candidates.loc[candidates["uid"].isin(parent_uids), "uid"]
    datasets = candidates[~candidates["parent_uid"].isin(published_parent_uids)].copy()

    # Correct a known date typo in the source inventory.
    datasets["update_datemadepublic"] = datasets["update_datemadepublic"].replace(
        {"August 9, 2-019": "August 9, 2019"}
    )

    datasets["update_datemadepublic"] = pd.to_datetime(
        datasets["update_datemadepublic"], format="mixed", errors="coerce"
    )

    datasets["last_data_updated_date"] = pd.to_datetime(
        datasets["last_data_updated_date"], errors="coerce"
    )

    datasets["datasetinformation_agency"] = (
        datasets["datasetinformation_agency"]
        .fillna("")
        .str.strip()
        .replace("", "Not filled out")
    )

    datasets["row_count"] = pd.to_numeric(
        datasets["row_count"], errors="coerce"
    ).fillna(0)

    datasets["update_updatefrequency"] = datasets["update_updatefrequency"].str.strip()

    return datasets


def aggregate_publications_by_agency(published_datasets):
    """Count published datasets and sum their reported row counts per agency."""
    return published_datasets.groupby("datasetinformation_agency", as_index=False).agg(
        numdatasets=("uid", "size"), row_count=("row_count", "sum")
    )


def calculate_dataset_freshness(published_datasets):
    """
    Classify datasets according to their expected update frequency.
    Compare elapsed calendar days against predefined update thresholds.
    """
    frequency = published_datasets["update_updatefrequency"].str.strip()
    has_threshold = frequency.isin(UPDATE_THRESHOLDS)
    freshness = published_datasets.loc[has_threshold, FRESHNESS_COLS].copy()

    freshness["update_updatefrequency"] = frequency.loc[has_threshold]
    thresholds = freshness["update_updatefrequency"].map(UPDATE_THRESHOLDS)

    today = pd.Timestamp.today().normalize()
    freshness["last_updated_ago"] = (
        today - freshness["last_data_updated_date"].dt.normalize()
    )
    has_update_date = freshness["last_data_updated_date"].notna()
    freshness["fresh"] = "Not determined"
    freshness.loc[has_update_date, "fresh"] = np.where(
        freshness.loc[has_update_date, "last_updated_ago"]
        >= thresholds.loc[has_update_date],
        "No",
        "Yes",
    )
    return freshness


def aggregate_freshness_by_agency(dataset_freshness):
    """Calculate the proportion of eligible datasets updated on time."""
    updates = dataset_freshness.assign(on_time=dataset_freshness["fresh"] == "Yes")

    freshness_by_agency = updates.groupby(
        "datasetinformation_agency", as_index=False
    ).agg(total_auto_count=("on_time", "size"), fresh_count=("on_time", "sum"))

    freshness_by_agency["fresh_pct"] = (
        freshness_by_agency["fresh_count"] / freshness_by_agency["total_auto_count"]
    )
    return freshness_by_agency


def calculate_release_compliance(release_tracker, published_datasets):
    """Assess releases due in the past 365 days against their latest plan date.

    Keep the earliest release per known UID before filtering by plan date.
    Scheduled releases remain eligible without a published dataset. A release
    is on time only if it occurred less than 14 days after the planned date.
    """

    eligible_statuses = ("Released", "Scheduled for release", "Under Review")
    date_columns = ("original_plan_date", "latest_plan_date", "release_date")
    releases = release_tracker[
        release_tracker["release_status"].isin(eligible_statuses)
    ].copy()

    releases = releases.rename(columns={"u_id": "uid"})
    releases[list(date_columns)] = releases[list(date_columns)].apply(pd.to_datetime)

    days_after_plan = (releases["release_date"] - releases["latest_plan_date"]).dt.days
    grace_period_days = 14
    on_time = days_after_plan < grace_period_days

    releases["within_grace_period_num"] = on_time
    releases["within_grace_period"] = on_time.map({True: "Yes", False: "No"})

    today = pd.Timestamp.today()
    releases["last_12_months"] = (
        today - releases["latest_plan_date"] < pd.Timedelta(days=365)
    ) & (releases["latest_plan_date"] <= today)
    releases["url"] = releases["url1"].map(
        lambda value: next(iter(value.values())) if isinstance(value, dict) else "NA"
    )
    # Keep the earliest release per UID while preserving plans without UIDs.
    releases_with_uid = (
        releases[releases["uid"].notna()]
        .sort_values(by="release_date")
        .drop_duplicates(subset="uid", keep="first")
    )
    releases_without_uid = releases[releases["uid"].isna()]

    releases = pd.concat([releases_with_uid, releases_without_uid], ignore_index=True)
    releases = releases.loc[releases["last_12_months"], TRACKER_COLS].copy()

    releases = releases.merge(
        published_datasets[["uid", "type", "datasetinformation_agency"]],
        on="uid",
        how="left",
    )
    # Use inventory agency names for consistency across dashboard metrics. 
    published_agency = releases["datasetinformation_agency"].where(
        releases["release_status"].eq("Released")
        & releases["datasetinformation_agency"].ne("Not filled out")
    )
    releases["datasetinformation_agency"] = published_agency.fillna(
        releases["agency"]
    ).fillna("Not filled out")

    is_published = releases["uid"].isin(published_datasets["uid"])
    is_scheduled = releases["release_status"].eq("Scheduled for release")
    return releases[is_published | is_scheduled].drop(columns=["agency"])


def aggregate_compliance_by_agency(release_compliance):
    """Count due plans, on-time releases and still-scheduled plans by agency."""
    releases = release_compliance.assign(
        overdue=release_compliance["release_status"].eq("Scheduled for release")
    )

    compliance_by_agency = releases.groupby(
        "datasetinformation_agency", as_index=False
    ).agg(
        tracker_dataset_count=("release_status", "size"),
        tracker_count_ontime=("within_grace_period_num", "sum"),
        overdue_datasets=("overdue", "sum"),
    )

    compliance_by_agency["pct_ontime"] = (
        compliance_by_agency["tracker_count_ontime"]
        / compliance_by_agency["tracker_dataset_count"]
    )
    return compliance_by_agency


def build_citywide_summary(
    publications_by_agency, freshness_by_agency, compliance_by_agency
):
    """Calculate citywide metrics from agency-level counts"""
    total_rows = publications_by_agency["row_count"].sum()
    total_datasets = publications_by_agency["numdatasets"].sum()
    scheduled_updates = freshness_by_agency["total_auto_count"].sum()
    freshness_rate = (
        freshness_by_agency["fresh_count"].sum() / scheduled_updates
        if scheduled_updates
        else np.nan
    )

    planned_releases = compliance_by_agency["tracker_dataset_count"].sum()
    compliance_rate = (
        compliance_by_agency["tracker_count_ontime"].sum() / planned_releases
        if planned_releases
        else np.nan
    )
    overdue_releases = compliance_by_agency["overdue_datasets"].sum()

    return pd.DataFrame(
        [
            {
                "Scope": "Citywide",
                "Number of rows": total_rows,
                "Number of datasets": total_datasets,
                "Percent of datasets updated on time": freshness_rate,
                "Percent of planned releases released on time within last 12 months": compliance_rate,
                "Number of overdue for release datasets": overdue_releases,
            }
        ]
    )


def build_agency_summary(
    publications_by_agency, freshness_by_agency, compliance_by_agency
):
    """Build a summary table for each agency."""
    agency_summary = (
        publications_by_agency.rename(columns={"row_count": "numrows"})
        .merge(freshness_by_agency, on="datasetinformation_agency", how="outer")
        .merge(compliance_by_agency, on="datasetinformation_agency", how="outer")
    )

    count_columns = [
        "overdue_datasets",
        "numdatasets",
        "numrows",
        "total_auto_count",
        "fresh_count",
        "tracker_dataset_count",
        "tracker_count_ontime",
    ]
    agency_summary[count_columns] = agency_summary[count_columns].fillna(0)

    agency_summary["fresh_pct"] = agency_summary["fresh_pct"].fillna(
        "No automated datasets"
    )

    agency_summary["pct_ontime"] = agency_summary["pct_ontime"].fillna(
        "No datasets in the tracker"
    )

    agency_summary = agency_summary[
        [
            "datasetinformation_agency",
            "numdatasets",
            "numrows",
            "fresh_pct",
            "pct_ontime",
            "overdue_datasets",
        ]
    ]

    agency_summary.rename(
        columns={
            "datasetinformation_agency": "Agency",
            "numdatasets": "Number of datasets",
            "numrows": "Number of rows",
            "fresh_pct": "Percent of datasets updated on time",
            "pct_ontime": "Percent of planned releases released on time within last 12 months",
            "overdue_datasets": "Number of overdue for release datasets",
        },
        inplace=True,
    )

    return agency_summary


def build_dataset_details(published_datasets, dataset_freshness, release_compliance):
    """Join dashboard metrics by UID and append plans without a published match."""
    all_datasets = published_datasets.merge(
        dataset_freshness[["uid", "fresh"]], on="uid", how="left", validate="one_to_one"
    ).merge(
        release_compliance[
            [
                "uid",
                "dataset_description",
                "latest_plan_date",
                "release_status",
                "release_date",
                "within_grace_period",
            ]
        ],
        on="uid",
        how="left",
    )
    # Include scheduled releases that are not yet in the published inventory.
    unmatched_plans = release_compliance[
        ~release_compliance["uid"].isin(all_datasets["uid"])
    ]
    all_datasets = pd.concat([all_datasets, unmatched_plans], ignore_index=True)

    all_datasets.loc[all_datasets.name.isna(), "name"] = all_datasets["dataset"]

    all_datasets = all_datasets.rename(
        columns={
            "update_automation": "automation",
            "update_updatefrequency": "update_frequency",
        }
    )

    all_datasets.loc[
        all_datasets["update_frequency"].isin(["Historical data", "As needed"]), "fresh"
    ] = "No regular updates"

    all_datasets.loc[
        all_datasets["release_status"] == "Scheduled for release", "fresh"
    ] = "Not yet released"

    all_datasets["fresh"] = all_datasets["fresh"].fillna("Not determined")

    all_datasets["within_grace_period"] = all_datasets["within_grace_period"].fillna(
        "Not in Open Plan Tracker"
    )

    all_datasets = all_datasets[
        [
            "datasetinformation_agency",
            "name",
            "url",
            "type",
            "update_datemadepublic",
            "last_data_updated_date",
            "automation",
            "update_frequency",
            "fresh",
            "latest_plan_date",
            "release_date",
            "within_grace_period",
            "row_count",
            "release_status",
            "dataset_description",
        ]
    ]

    all_datasets.rename(
        columns={
            "datasetinformation_agency": "Agency",
            "name": "Dataset name",
            "url": "URL",
            "type": "Asset type",
            "update_datemadepublic": "Date made public",
            "last_data_updated_date": "Last updated on",
            "automation": "Automation",
            "update_frequency": "Update frequency",
            "fresh": "Updated on time",
            "latest_plan_date": "Latest Open Data Plan release date",
            "release_date": "Open Data Plan release date",
            "within_grace_period": "Planned releases released on  time within last 12mo?",
            "row_count": "Number of rows",
            "release_status": "Open Data Plan release status",
            "dataset_description": "Description",
        },
        inplace=True,
    )

    return all_datasets


def build_unreleased_datasets(dataset_details):
    """Select due plans still scheduled for release from the labeled dataset export."""
    is_scheduled = dataset_details["Open Data Plan release status"].eq(
        "Scheduled for release"
    )
    return dataset_details.loc[
        is_scheduled,
        ["Agency", "Dataset name", "Description", "Latest Open Data Plan release date"],
    ]


def write_csv_outputs(outputs, output_dir):
    """Write each dashboard table to CSV files in the output directory."""
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    for key, filename in CSV_FILENAMES.items():
        outputs[key].to_csv(output_dir / filename, index=False, date_format="%Y-%m-%d")


def write_dashboard_snapshot(outputs, output_dir):
    """Write the five dashboard tables to a single JSON file."""
    snapshot = {}

    for name, table in outputs.items():
        records = table.astype(object).where(table.notna(), None)
        snapshot[name] = records.to_dict(orient="records")
    snapshot["citywide"] = snapshot["citywide"][0]
    snapshot["agencies"] = snapshot.pop("agency")

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    with (output_dir / "dashboard.json").open("w", encoding="utf-8") as file:
        json.dump(snapshot, file, default=lambda date: date.strftime("%Y-%m-%d"), allow_nan=False)


def run_pipeline():
    """Fetch both Socrata sources and refresh the CSV and JSON outputs."""
    inventory = fetch_socrata_dataset(INVENTORY_UID, bypass_proxy=True)
    update_dates = build_update_dates(inventory)
    logger.info(
        "Inventory asset types:\n%s",
        inventory["type"].value_counts(dropna=False).sort_index(),
    )

    published_datasets = prepare_published_datasets(inventory)
    update_frequencies = published_datasets["update_updatefrequency"]
    logger.info(
        "List of available update frequencies:\n%s",
        update_frequencies.value_counts(dropna=False).sort_index(),
    )

    logger.info(
        "Unused update frequencies:\n%s",
        set(update_frequencies.unique()).difference(UPDATE_THRESHOLDS),
    )
    dataset_freshness = calculate_dataset_freshness(published_datasets)

    release_tracker = fetch_socrata_dataset(TRACKER_UID, bypass_proxy=True)
    logger.info(
        "Release status values:\n%s",
        release_tracker["release_status"].value_counts(dropna=False).sort_index(),
    )

    release_compliance = calculate_release_compliance(
        release_tracker, published_datasets
    )

    publications_by_agency = aggregate_publications_by_agency(published_datasets)
    freshness_by_agency = aggregate_freshness_by_agency(dataset_freshness)
    compliance_by_agency = aggregate_compliance_by_agency(release_compliance)

    dataset_details = build_dataset_details(
        published_datasets, dataset_freshness, release_compliance
    )
    outputs = {
        "citywide": build_citywide_summary(
            publications_by_agency, freshness_by_agency, compliance_by_agency
        ),
        "agency": build_agency_summary(
            publications_by_agency, freshness_by_agency, compliance_by_agency
        ),
        "datasets": dataset_details,
        "dates": update_dates,
        "not_released": build_unreleased_datasets(dataset_details),
    }

    output_dir = Path("output")
    write_csv_outputs(outputs, output_dir)
    write_dashboard_snapshot(outputs, output_dir)


if __name__ == "__main__":
    run_pipeline()
