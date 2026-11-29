> **November 15 update:** News summaries and SEC filing-text collection and time-aware text features are now implemented. See [news/report extension](news_reports.md). This update supersedes earlier statements that text is future work. Historical coverage and live text collection remain unverified.

# RQ 1.2 — Big Data Processing Environment

This is a draft for the **Canvas group home page**, as required by the PDF. Replace the bracketed
fields after establishing and testing the team's environment. The code package does not provision
accounts or establish team/instructor access.

## Platform Selection

Our intended shared platform is **Databricks with classic Spark compute**, Python, Spark SQL,
Spark MLlib, and partitioned Parquet. A shared Unity Catalog Volume holds raw, prepared, and model
data. Source code and documentation are managed in GitHub. Local Spark 4.0.1 and Docker provide a
reproducible development environment; local mode is not a distributed cluster deployment.

Use a workspace/runtime that supports classic PySpark ML estimators and a shared filesystem Volume.
Free/limited accounts may not provide these capabilities; verify the actual plan and permissions.
If the course supplies another Spark platform, the same package can run there with a shared mount.

Workspace URL: **[fill after provisioning]**  
Compute/runtime: **[fill actual runtime and Spark version]**  
Shared data root: **[fill /Volumes/catalog/schema/volume/TradingCS483 or an equivalent shared mount]**  
Team GitHub repository: **[fill actual URL]**

## Team Collaboration

Each team member uses an individual account in the shared workspace and can attach to the selected
compute. Grant the team appropriate workspace, compute, and Volume read/write permissions. Each member
works on a personal Git branch/folder, opens a pull request, and reviews another member's changes.
Keep code/docs under Git; keep secrets and vendor datasets outside Git. Use workspace secrets or
environment variables for Alpaca credentials and the SEC contact identifier.

Use one ingestion/prepare writer per dataset root, or separate roots for independent experiments.
Parquet overwrite in this starter is not a transaction manager for concurrent jobs. Shared data must
be visible to Spark workers, not only to a notebook driver's local disk.

Suggested task ownership, to confirm with the team: source access/collection; Spark preparation and
quality; models/backtests; environment/reporting. These assignments are a proposal, not an existing agreement.

## Initial Validation

The supplied `smoke` command starts Spark, generates 10,000 rows, writes partitioned Parquet, reads it
back, and asserts row count 10,000 and ID sum 49,995,000. It writes a machine-readable validation report.

The development copy was actually run successfully with **Spark 4.0.1, Python 3.12.14, local[2]** on
November 14, 2026 (America/Chicago). See `examples/synthetic_check/environment_validation.json` for
its UTC timestamp and checks. This verifies the implementation in that environment only.

For the required shared-environment demonstration:

1. Import/open `notebooks/01_checkpoint_databricks.py` from the team's Git folder.
2. Install its Python dependencies; set the actual repository root and shared data-root widgets.
3. Attach to classic compute and run the smoke-test cells using the existing Spark session.
4. Save the notebook output and generated `environment_validation.json`.
5. Have each member access the notebook/data and run the same test from their own account.

| Member | Can open workspace/code | Can read/write shared data | Smoke test date/result |
| --- | --- | --- | --- |
| Edgar Brizuela | To verify | To verify | To record |
| Alex Stanson | To verify | To verify | To record |
| Khoi Viet Le | To verify | To verify | To record |
| Dillon Pathammavong | To verify | To verify | To record |

After collecting real market data, also attach `reports/data_profile.json` and record the tested symbols,
date range, feed, record count, stored bytes, invalid rows, and missing-session observations.

## Sharing with Instructors

Invite the instructors' verified accounts to the team workspace with permission to view the notebook,
observe the selected compute/job outputs, and read the intended data/report locations. Give them access
to the GitHub repository. Keep secrets restricted and confirm dataset sharing is permitted by its terms.

Instructor workspace/notebook URL: **[fill]**  
Instructor access verified by / date: **[fill after verifying]**  
Read-only report/data location: **[fill]**

If workspace policy does not permit instructor accounts, confirm an acceptable alternative with the
course staff, such as a supervised demonstration plus exported notebook output. Do not claim access
has been granted merely because a URL exists.

## Submission checklist

- Enroll all members in the Canvas group.
- Commit `data_selection.md`, code, configuration, and documentation to the team's GitHub repository.
- Fill all environment fields above and verify actual team/instructor permissions.
- Run the initial validation in that chosen shared environment and attach the evidence.
- Put RQ 1.2 information on the Canvas group page; the Markdown file alone is not that submission.

Reference: [Databricks Git folders](https://docs.databricks.com/aws/en/repos/git-operations-with-repos)
and [workspace sharing](https://docs.databricks.com/aws/en/workspace/workspace-browser/).
