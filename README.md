# ClaimSight: daily healthcare claims pipeline on Azure

An end-to-end data engineering project. Every day it collects data from three different
platforms, processes it through bronze → silver → gold layers, enforces data-quality rules, and
publishes analytics tables. There are three environments (dev, test, prod), and CI/CD with GitHub
Actions deploys to them and tests each one.

## The business problem

A health insurer receives:

| Source | Platform | Arrives as | Ingestion pattern |
|---|---|---|---|
| **Claims** from partner clinics | File drop (SFTP-style container) | CSV, any time of day | Pick up, copy, archive, delete |
| **Members** (system of record) | Azure SQL Database | Table | Incremental via high-watermark |
| **Provider directory** | Public REST API (CMS NPI Registry) | JSON | API call per state/specialty |

Analysts need trusted daily tables: claims enriched with member and provider details, provider
performance per month (volume, paid amounts, denial rate) and member cost summaries. Bad records
must be quarantined with a reason, not silently dropped.

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    V[Vendor CSV drop] --> ADF
    S[(Azure SQL<br/>members)] --> ADF
    A[NPI Registry API] --> ADF
  end
  ADF[Azure Data Factory<br/>pl_master_daily<br/>06:00 IST] --> L[(ADLS landing/<br/>source/date/)]
  ADF -- starts job --> DBX
  subgraph DBX[Databricks job: claimsight_daily]
    B[bronze<br/>raw + audit] --> SI[silver<br/>clean, dedupe,<br/>SCD2, quarantine] --> G[gold<br/>facts and aggregates] --> DQ{data quality<br/>gate}
  end
  L --> B
  DQ -- fail --> AL[Azure Monitor alert<br/>email]
  G --> BI[Power BI / SQL]
```

| Layer | Tables (Unity Catalog `claimsight_<env>`) | Write pattern |
|---|---|---|
| bronze | `claims_raw`, `members_raw`, `providers_raw` | Replace the run-date partition (idempotent) |
| silver | `claims` (MERGE, latest version wins), `claims_rejected` (with `dq_failures`), `members` (**SCD Type 2**), `providers` | MERGE / SCD2 |
| gold | `fact_claims`, `provider_monthly`, `member_cost_summary`, `dim_member`, `dim_provider` | Full rebuild |
| ops | `dq_results` | One row per check per day |

**Data-quality rules** (silver): claim ID present, member ID present, 10-digit NPI, valid service
date, billed amount ≥ 0, paid ≤ billed, known status. The **gate** (after gold) fails the run if
the gold and silver counts disagree, keys are null, or more than 5% of the day's claims were rejected.

## Environments

| | dev | test | prod |
|---|---|---|---|
| Resource group | `rg-claimsight-dev` | `rg-claimsight-test` | `rg-claimsight-prod` |
| Purpose | Build and try things; ADF Studio linked to Git | Automated integration testing | Real runs |
| Deploys | Automatically on merge | Automatically after dev passes | **After a reviewer approves** |
| Tests run after deploy | Smoke | **Integration** (fixture data, exact results) | Smoke (read-only) |
| Storage redundancy / soft delete | LRS / 7 days | LRS / 7 days | LRS / 14 days, Key Vault purge protection |
| Alert severity | 3 | 3 | 1 |

Each environment has: ADLS Gen2 storage (`vendor-drop`, `landing`, `lake`), Key Vault, Data Factory
with managed identity, Databricks workspace (premium, Unity Catalog), access connector, Azure SQL
(serverless, free offer), Log Analytics, and an alert rule plus action group.
**No passwords or keys anywhere:** storage has shared-key access disabled, SQL is Entra-only, and
GitHub signs in to Azure with OIDC federated credentials.

## CI/CD

```mermaid
flowchart LR
  PR[Pull request] --> CI[CI: lint, unit tests,<br/>Bicep build,<br/>ADF validate + export]
  M[Merge to main] --> CI2[CI] --> D[Deploy dev<br/>+ smoke tests] --> T[Deploy test<br/>+ integration tests] --> AP{{Approval}} --> P[Deploy prod<br/>+ smoke tests]
  I[infra/ changes] --> IW[Infrastructure workflow<br/>PR: what-if<br/>main: dev → test → prod]
```

| Workflow | Trigger | What it does |
|---|---|---|
| [ci.yml](.github/workflows/ci.yml) | Every PR, and the first stage of each release | `ruff`, **16 PySpark unit tests**, wheel build, Bicep compile, ADF validation, ARM export (artifact) |
| [release.yml](.github/workflows/release.yml) | Merge to `main` | CI, then dev, then test, then prod (prod waits for approval) |
| [deploy.yml](.github/workflows/deploy.yml) | Called once per environment | Deploys the ADF ARM template with per-environment overrides, deploys the Databricks bundle, runs that environment's tests |
| [infrastructure.yml](.github/workflows/infrastructure.yml) | Changes under `infra/` | PR: `what-if` preview; main: deploy dev, then test, then prod |

**How ADF moves between environments:** you author in ADF Studio on **dev**, saving to Git in `adf/`.
CI runs Microsoft's `@microsoft/azure-data-factory-utilities` to validate and export one ARM
template. `Azure/data-factory-deploy-action` deploys it to each factory, overriding the storage
URL, SQL server and Databricks URL, and stops and restarts triggers around the deployment.

## Testing at every level

| Level | Where | What it proves |
|---|---|---|
| Unit | CI (local Spark) | Cleaning, dedupe, rules, SCD2 (new / changed / unchanged), provider flattening, gold aggregates. [tests/unit](tests/unit) |
| Smoke | dev, prod | ADF has all 5 pipelines, the trigger is running, linked services point at this environment; Databricks can reach the catalog and landing zone (read-only) |
| Integration: Databricks | test | Loads [known fixture data](src/claimsight/fixtures/README.md), runs bronze/silver/gold **twice** (idempotency), runs the DQ gate, and asserts exact results (7 valid, 2 rejected with reasons, totals, denial rate) |
| Integration: Data Factory | test | Drops a real file in `vendor-drop`, runs `pl_ingest_vendor_claims`, checks it landed, was archived and was removed |
| Runtime gate | every daily run | `data_quality` task fails the job (and alerts) when thresholds break |

## Repository layout

```
infra/                 Bicep: main.bicep (subscription) + modules/platform.bicep + params/<env>.bicepparam
adf/                   Data Factory in Git format (pipelines, datasets, linked services, trigger)
src/claimsight/        PySpark package: transforms.py (pure logic), tables.py (Delta I/O), jobs.py (task entry points)
resources/             Databricks job definitions (daily, smoke); integration job lives in databricks.yml (test only)
databricks.yml         Databricks Asset Bundle with personal/dev/test/prod targets
tests/unit/            pytest + local Spark
sql/                   Source schema, ADF access grant, sample members
scripts/setup/         One-time bootstrap (Azure ↔ GitHub OIDC) and per-environment configuration
scripts/ci/            ADF smoke and ingestion tests used by the pipeline
scripts/generate_sample_data.py   Realistic daily claim files for dev
```

## Setting it up

Prerequisites: an Azure subscription where you are Owner, a GitHub repo, and the `az`, `gh`,
`databricks` and `sqlcmd` CLIs.

1. **Push this folder to a new GitHub repository.**
2. **Connect GitHub to Azure** (app registration, OIDC trust, roles, environments, variables):
   ```powershell
   ./scripts/setup/1_bootstrap_github_azure.ps1 -GitHubRepo "<owner>/<repo>" -AlertEmail "<you@example.com>"
   ```
3. **Create the infrastructure:** GitHub → Actions → *Infrastructure* → Run workflow (approve prod when asked).
4. **Configure each environment** (SQL schema, Unity Catalog, permissions, GitHub variables):
   ```powershell
   ./scripts/setup/2_configure_environment.ps1 -Env dev  -GitHubRepo "<owner>/<repo>"
   ./scripts/setup/2_configure_environment.ps1 -Env test -GitHubRepo "<owner>/<repo>"
   ./scripts/setup/2_configure_environment.ps1 -Env prod -GitHubRepo "<owner>/<repo>"
   ```
5. **Deploy the pipelines:** Actions → *Release* → Run workflow. Watch dev → test (integration tests) → approve prod.
6. **Try a day in dev:**
   ```powershell
   python scripts/generate_sample_data.py --date 2026-12-11 --rows 500 --out out
   az storage fs file upload -f vendor-drop -p claims/claims_20261211.csv -s out/claims_20261211.csv --account-name stclaimsightdev2026 --auth-mode login
   ```
   Then trigger `pl_master_daily` in ADF Studio, or wait for 06:00 IST.

## Day-to-day development

```text
git checkout -b feature/denial-reasons
# change src/ or adf/ (ADF Studio saves to your branch)
pytest                                   # unit tests locally
databricks bundle deploy -t personal     # your own copy of the jobs in dev
git push → open PR → CI must pass → merge → release goes dev → test → (approve) prod
```

## Cost (free trial guidance)

- Databricks is the main cost. Jobs use **single-node job clusters** that exist only while a job runs,
  and smoke tests use serverless. No always-on clusters.
- Azure SQL uses the **free offer** (pauses instead of billing).
- ADF, storage, Key Vault and Log Analytics cost cents at this volume.
- Three environments triple the fixed parts. To save money, stop the dev and test triggers in ADF, or
  delete `rg-claimsight-test` when you're not working and recreate it with the Infrastructure workflow.

## Interview talking points

Metadata-light, idempotent ingestion · high-watermark incremental loads · SCD Type 2 ·
quarantine with reasons instead of dropping rows · data-quality gate that fails the run ·
medallion architecture on Unity Catalog · infrastructure as code · OIDC (no secrets) ·
ADF CI/CD with ARM export and overrides · Databricks Asset Bundles · environment promotion
with approval · unit, integration and smoke tests at the right stages · monitoring and alerting.
