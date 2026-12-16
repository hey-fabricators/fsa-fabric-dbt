# dbt on Microsoft Fabric: a step-by-step guide

<img src="images/dbt.png" alt="dbt" width="72" align="right">

A hands-on guide to using dbt with Microsoft Fabric, built around a real, public dataset: the UK Food Standards Agency (FSA) food hygiene ratings. You land the data in a medallion Lakehouse, build a star schema on top of it with dbt, and run it both on your own machine and in Fabric's dbt job.

This is the companion to the **Hey Fabricators!** video on the same topic. Watch the video for the walkthrough, or follow this page at your own pace.

![dbt-fabric](https://img.shields.io/badge/dbt--fabric-1.12.0-FF694A) ![Microsoft Fabric](https://img.shields.io/badge/Microsoft%20Fabric-Warehouse-107C10) ![Data: OGL v3.0](https://img.shields.io/badge/data-OGL%20v3.0-blue) ![Code: MIT](https://img.shields.io/badge/code-MIT-lightgrey)

> **Video:** [Watch the walkthrough on YouTube](https://youtu.be/l3JIKHlGhbU)

**Quick start** (full detail in the sections below):

```bash
bash scripts/01_create_fabric_items.sh   # Fabric items + .env
# add your two connection IDs to .env (see section 4)
bash scripts/02_deploy_fabric_items.sh   # notebooks, dbt job, pipeline; then run the pipeline in Fabric
python -m venv .venv && .venv\Scripts\activate && pip install -r requirements.txt
dbt debug && dbt build                   # gold layer, built and tested
```

![The big picture: the FSA API lands in a bronze Lakehouse, is flattened into a silver Lakehouse, and dbt builds a gold Warehouse](images/01-architecture.png)

## Contents

1. [What dbt is](#1-what-dbt-is)
2. [What is in this repo](#2-what-is-in-this-repo)
3. [What you need](#3-what-you-need)
4. [Create the Fabric items and land the data](#4-create-the-fabric-items-and-land-the-data)
5. [Set up your local dbt environment](#5-set-up-your-local-dbt-environment)
6. [Connect dbt to the Warehouse](#6-connect-dbt-to-the-warehouse)
7. [Tell dbt where the data is](#7-tell-dbt-where-the-data-is)
8. [Build the gold layer](#8-build-the-gold-layer)
9. [Add tests](#9-add-tests)
10. [Run it and check the result](#10-run-it-and-check-the-result)
11. [See the lineage](#11-see-the-lineage)
12. [Run it in Fabric](#12-run-it-in-fabric)
13. [My take: local or Fabric?](#13-my-take-local-or-fabric)
14. [What this guide skips](#14-what-this-guide-skips)
15. [Troubleshooting](#15-troubleshooting)
16. [Data, licence and sources](#16-data-licence-and-sources)

---

## 1. What dbt is

dbt stands for **data build tool**. It is a Python package, but you don't need to know any Python to use it. In one line: it takes the `SELECT` statements you write and builds them as tables and views in your warehouse, in the right order.

Each of those `SELECT` statements is called a **model**. dbt reads them and works out which one depends on which. It doesn't extract data and it doesn't load data. It is the **T** in ELT and it does that one job properly.

**Where it came from.** dbt started in 2016 at a small consultancy in Philadelphia called Fishtown Analytics, founded by Tristan Handy with Drew Banin and Connor McArthur. They built it for their own client work and it spread from there. In 2021 the company renamed itself dbt Labs, after the product. dbt Core is still open source.

**Why it matters. Four things:**

1. **It's SQL.** If you can write a `SELECT`, you can build with dbt. Your models are plain files in a git repo, so you get branches, pull requests and code review.
2. **`ref()`.** You don't hard-code table names. You reference other models and dbt builds the dependency graph from that. Lineage for free.
3. **Tests.** Is this column unique? Is it ever null? Declare it in a few lines of YAML and dbt checks it on every run.
4. **Docs.** Descriptions live next to the code and dbt generates a documentation site from them.

**It isn't a Fabric thing.** dbt is used across many platforms. It is common in Snowflake solutions and works well on Databricks too. That gives you portability: Microsoft's own tutorial points out you can move a project to a different warehouse by changing the adapter. And because it is so widely used, plenty of analytics engineers already know it.

## 2. What is in this repo

```
fsa-fabric-dbt/
├── fabric/
│   ├── Storage/
│   │   ├── DE_LH_100_BRONZE_FSA.Lakehouse/        bronze Lakehouse definition
│   │   ├── DE_LH_200_SILVER_FSA.Lakehouse/        silver Lakehouse definition
│   │   └── DW_WH_300_GOLD_FSA.Warehouse/          gold Warehouse definition
│   └── Engineering/
│       ├── Notebooks/
│       │   ├── DE_NB_100_BRONZE_FSAIngest.Notebook/    API to bronze JSON
│       │   └── DE_NB_200_SILVER_FSAFlatten.Notebook/   bronze JSON to silver Delta
│       └── Pipelines/
│           ├── DE_DBT_300_FSA.DataBuildToolJob/             the dbt job (reads this repo from GitHub)
│           └── DF_PL_000_MASTER_FSAEndToEnd.DataPipeline/   bronze, silver, then the dbt job
├── dbt_project.yml          the dbt project sits at the repo root (the Fabric dbt job needs this)
├── profiles.yml.example
├── macros/generate_schema_name.sql
├── models/
│   ├── sources.yml
│   └── gold/
│       ├── dim/             establishment, local_authority, rating, date
│       ├── fact/            establishment_rating
│       └── schema.yml       descriptions and tests
├── scripts/
│   ├── 01_create_fabric_items.sh     creates the Fabric items, writes .env
│   └── 02_deploy_fabric_items.sh     publishes the notebooks, dbt job and pipeline
├── images/                  README diagrams and the dbt icon (upload dbt.png as the workspace image)
├── .env.example
└── requirements.txt
```

**Why the dbt project is at the root, not in a `dbt/` folder.** When a Fabric dbt job runs a project from GitHub, Microsoft's docs require `dbt_project.yml` to be in the root directory of the repository.

Item names follow the [Hey Fabricators! Fabric best practices](https://github.com/hey-fabricators/fabric-best-practices): `<Workload>_<ItemType>_<Index>_<Stage>_<Description>`.

### The data

The FSA publishes hygiene ratings for food businesses through a public API. It comes back as one big flat list of establishments, so the interesting job is splitting it into a star schema.

This repo keeps the data small and focused:

- **Takeaway and sandwich shops only** (FSA business type 7844), across **all regions**.
- **FHRS only.** That is England, Wales and Northern Ireland. Scotland runs a different scheme (FHIS) with Pass and Improvement Required outcomes and no scores, so it is left out.
- Around **57,000 establishments** at the time it was built.
- The API only returns each business's **current** rating, so everything here is a snapshot of the latest ingest, not a history.

![Flat list in, star schema out: the silver establishments table becomes a fact and four dimensions](images/03-star-schema.png)

## 3. What you need

![What you need: Python, VS Code, Azure CLI, dbt and optionally the Fabric CLI on your machine; two Lakehouses and a Warehouse in one Fabric workspace](images/02-what-you-need.png)

On your machine:

- Python
- VS Code
- The Azure CLI
- `dbt-fabric` (from `requirements.txt`, it brings `dbt-core` with it). It connects through `mssql-python`, which bundles its own driver, so there is no separate ODBC install
- The Fabric CLI (`fab`), if you want the scripts to create and deploy the Fabric items for you
- On Windows, Git Bash to run the `.sh` scripts (plain `bash` from PowerShell is WSL and will not work)

In Fabric, three items **in the same workspace**:

- A **bronze Lakehouse**, where the raw JSON lands
- A **silver Lakehouse** with schemas turned on, holding clean Delta tables in a schema called `fsa`
- An empty **gold Warehouse** to build into

**Lakehouse in, Warehouse out.** The Lakehouse is where the data lives. But dbt needs somewhere it can write to, and the SQL analytics endpoint on a Lakehouse is read-only. So dbt builds into the Warehouse.

## 4. Create the Fabric items and land the data

You need a Fabric workspace and a login first. Then:

```bash
# 1. Create the folders, Lakehouses and Warehouse, and write .env
bash scripts/01_create_fabric_items.sh

# 2. Add the two connection IDs to .env (see below)

# 3. Publish the notebooks, dbt job and pipeline
bash scripts/02_deploy_fabric_items.sh
```

The deploy script needs two connections, created once in the Fabric portal under **Manage connections and gateways**. Add their IDs to `.env` before you run it:

- `GITHUB_CONNECTION_ID`: a GitHub connection to this repo (or your fork), using a classic personal access token. The dbt job reads the project through it.
- `DBT_CONNECTION_ID`: a "dbt job" connection. The pipeline uses it to run the dbt job.

The first script rewrites `.env`, so if you re-run it, add the IDs again.

Both scripts use the Fabric CLI, look item IDs up at run time (none are committed) and can be re-run safely. The first one writes your workspace and item details to `.env`, which is gitignored. Copy `.env.example` to see what it holds.

Now run the pipeline `DF_PL_000_MASTER_FSAEndToEnd` from the Fabric portal. It runs two notebooks in order, then the dbt job:

1. **`DE_NB_100_BRONZE_FSAIngest`** calls the FSA API and saves the raw JSON to `Files/bronze/fsa/<run date>/` in the bronze Lakehouse.
2. **`DE_NB_200_SILVER_FSAFlatten`** reads that JSON and writes typed Delta tables to the `fsa` schema of the silver Lakehouse: `establishments`, `authorities`, `business_types`, `ratings` and `regions`.

Both notebooks are plain Python (polars and deltalake), so they need no Spark session.

That is the bronze and silver layers done, and the last activity builds gold with the dbt job. Everything from here on explains the dbt part, and how to run it yourself.

## 5. Set up your local dbt environment

Make a virtual environment and install the packages.

```bash
python -m venv .venv
.venv\Scripts\activate        # on macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

`requirements.txt` installs `dbt-fabric`, the adapter that talks to Fabric (Microsoft maintain it). It brings `dbt-core`, the engine, with it.

> **Already have dbt Fusion installed?** Some machines have the dbt Fusion CLI on the PATH. This project uses dbt Core, so always run `dbt` from the activated virtual environment. `dbt --version` should report dbt Core.

The project itself is already scaffolded at the repo root. If you were starting from nothing you'd run `dbt init`, which creates the same shape: a `models/` folder for your `SELECT` statements and a `dbt_project.yml` for the config.

## 6. Connect dbt to the Warehouse

This is the bit that trips people up. dbt reads a file called `profiles.yml`. By default it lives in a `.dbt` folder in your home directory, **not in your repo**. That keeps credentials out of git.

The repo ships an example, `profiles.yml.example`:

```yaml
fsa_fabric_dbt:
  target: dev
  outputs:
    dev:
      type: fabric
      server: "{{ env_var('WAREHOUSE_SQL_ENDPOINT') }}"
      database: "{{ env_var('GOLD_WAREHOUSE') }}"
      schema: gold
      authentication: CLI   # uses your az login session
      threads: 4
```

- `server` is the SQL connection string from your Warehouse settings. `database` is the Warehouse name. Both come from `.env`.
- `authentication: CLI` means dbt borrows your Azure login. Good for development. For automation you'd use a service principal.
- `threads: 4` lets dbt build up to four independent models at once.

Copy the file to `~/.dbt/profiles.yml` (or point `DBT_PROFILES_DIR` at a folder that holds it). dbt doesn't read `.env` itself, so load the values into your shell first. In PowerShell:

```powershell
Get-Content .env | ForEach-Object {
  if ($_ -match '^\s*([^#=]+)=(.*)$') { Set-Item "env:$($matches[1].Trim())" $matches[2].Trim() }
}
```

> **Using the VS Code dbt extension?** The extension doesn't read `.env` or your shell variables, so the `env_var()` lines above fail with "environment variable not found". In the copy in `~/.dbt/profiles.yml`, type the real `server` and `database` values instead (neither is a secret). Also keep the profile out of the project folder (the repo root): dbt prefers a `profiles.yml` there over the one in `~/.dbt`. And if you have more than one `az` account, make sure the editor sees the one that owns the Warehouse (see Troubleshooting).

> **Heads up:** the Microsoft Learn tutorial uses a `host` key and the dbt docs show `server`. This project uses `server`. Run `dbt debug` on the version you install and use whichever passes.

Now sign in and test the connection:

```bash
az login
dbt debug
```

All checks passed? You're connected. If not, check you have run `az login` and that `WAREHOUSE_SQL_ENDPOINT` is right.

## 7. Tell dbt where the data is

First tell dbt where silver lives. That is called a **source**.

```yaml
# models/sources.yml
version: 2
sources:
  - name: silver
    database: DE_LH_200_SILVER_FSA
    schema: fsa
    tables:
      - name: establishments
      - name: authorities
      - name: business_types
      - name: ratings
      - name: regions
```

The silver Lakehouse is a different database from the Warehouse, so dbt reaches across to it using the `database:` line. The schema is `fsa` because the Lakehouse has schemas on and this data has its own. dbt only needs to read from silver, so read-only is fine.

> **Heads up:** a Warehouse reading a Lakehouse in the same workspace works from your machine. Test it again in the dbt job (section 12) before you rely on it there.

## 8. Build the gold layer

### No staging layer

The classic dbt pattern is staging, then marts. In a medallion Lakehouse I wouldn't tend to bother. **The silver layer already does the staging job**, so dbt is only used for the gold layer.

### Where gold lands

Gold is built as tables, into a `dim` schema and a `fact` schema in the Warehouse. Two small bits of config do that.

```yaml
# dbt_project.yml
name: fsa_fabric_dbt
version: "1.0.0"
profile: fsa_fabric_dbt
model-paths: ["models"]
macro-paths: ["macros"]
models:
  fsa_fabric_dbt:
    gold:
      +materialized: table
      dim:
        +schema: dim
      fact:
        +schema: fact
```

By default dbt glues the target schema and a custom schema together (`gold_dim`). This one-line macro uses the custom schema exactly as written, so you get `dim` and `fact`:

```sql
-- macros/generate_schema_name.sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ custom_schema_name | trim if custom_schema_name else target.schema }}
{%- endmacro %}
```

### Dimensions first

Each dimension is a `SELECT` from silver. Pick the columns, give them proper names, done. The keys are the natural keys already in the data.

```sql
-- models/gold/dim/establishment.sql
select
    fhrs_id,
    business_name,
    address_line_1,
    address_line_2,
    address_line_3,
    address_line_4,
    post_code,
    cast(latitude as decimal(9, 6))   as latitude,
    cast(longitude as decimal(9, 6))  as longitude
from {{ source('silver', 'establishments') }}
```

The local authority dimension joins two silver tables, so the region is flattened in rather than split out into its own dimension:

```sql
-- models/gold/dim/local_authority.sql
select
    a.local_authority_code,
    a.local_authority_id,
    a.local_authority_name,
    a.region_name,
    r.region_code
from {{ source('silver', 'authorities') }} a
left join {{ source('silver', 'regions') }} r on r.region_name = a.region_name
```

The rating dimension is the FHRS scale, 0 to 5:

```sql
-- models/gold/dim/rating.sql
select
    cast(rating_name as int) as rating_value,
    cast(rating_name as int) as rating_sort,
    rating_key_name as rating_label
from {{ source('silver', 'ratings') }}
where scheme_type_id = 1
```

### The fact

The fact table is the same idea. One row per establishment: keys to the dimensions, the rating and the scores. Nothing clever.

```sql
-- models/gold/fact/establishment_rating.sql
select
    fhrs_id,
    local_authority_code,
    cast(rating_value as int)                    as rating_value,
    cast(rating_date as date)                    as rating_date,
    cast(hygiene_score as int)                   as hygiene_score,
    cast(structural_score as int)                as structural_score,
    cast(confidence_in_management_score as int)  as confidence_in_management_score,
    new_rating_pending,
    1 as rating_count
from {{ source('silver', 'establishments') }}
where rating_date > '1901-01-01'
```

The `where` clause matters. The source marks Exempt, Awaiting Inspection and Awaiting Publication businesses with placeholder dates in 1900 or 1901, so only scored ratings (0 to 5) make it into the fact. Higher ratings are better. Lower scores are better.

### A model that depends on models

Now something that shows dependencies: a date dimension built from the fact's own rating dates. It uses plain SQL, so there is no package to install.

```sql
-- models/gold/dim/date.sql
with bounds as (
    select
        datefromparts(min(year(rating_date)), 1, 1)   as start_date,
        datefromparts(max(year(rating_date)), 12, 31) as end_date
    from {{ ref('establishment_rating') }}
),
digits as (
    select n from (values (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) as d(n)
),
numbers as (
    select a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n as n
    from digits a cross join digits b cross join digits c cross join digits d cross join digits e
),
days as (
    select dateadd(day, numbers.n, bounds.start_date) as date_day, bounds.end_date
    from numbers cross join bounds
)
select
    date_day                          as date,
    year(date_day)                    as year,
    datepart(quarter, date_day)       as quarter,
    month(date_day)                   as month,
    cast(datename(month, date_day) as varchar(10))   as month_name,
    day(date_day)                     as day_of_month,
    cast(datename(weekday, date_day) as varchar(10)) as day_name,
    cast(format(date_day, 'yyyy-MM') as varchar(7)) as year_month
from days
where date_day <= end_date
```

Look at the `ref()` call. The date dimension has to wait for the fact, because it needs its dates. The other three dimensions don't depend on anything but silver, so dbt can build them at the same time as the fact.

## 9. Add tests

Two kinds of test here. `unique` and `not_null` on keys, and `relationships` tests on the fact: every key in the fact has to exist in its dimension. There is also an `accepted_values` test that pins the rating to `'0'` to `'5'`.

Here is the shape, for the fact's primary key and one of its foreign keys:

```yaml
# models/gold/schema.yml (extract)
models:
  - name: establishment_rating
    columns:
      - name: fhrs_id
        data_tests:
          - unique
          - not_null
          - relationships: {arguments: {to: ref('establishment'), field: fhrs_id}}
      - name: local_authority_code
        data_tests:
          - not_null
          - relationships: {arguments: {to: ref('local_authority'), field: local_authority_code}}
```

The full file also holds a description for every model and column, which is what feeds the docs site in section 11.

> `data_tests:` needs dbt Core 1.8 or newer. The `arguments:` wrapper is the current syntax for generic test arguments. Older versions put `to` and `field` straight under the test.

## 10. Run it and check the result

```bash
dbt run
dbt test
```

(`dbt build` does both in dependency order.) Five models build, then the tests run. Open the Warehouse in the Fabric portal and the tables are there, in the `dim` and `fact` schemas: built from code in a git repo, not clicked together.

## 11. See the lineage

```bash
dbt docs generate
dbt docs serve
```

![Lineage: four sources feed three dimensions and a fact, and the fact feeds the date dimension](images/04-lineage.png)

Lakehouse sources on the left, models in the middle, the date dimension on the right. You never drew that. dbt worked it out from the `source()` and `ref()` calls.

## 12. Run it in Fabric

That all runs on your laptop. Fabric also has a **dbt job** item inside Data Factory, so you can run the same project in the service.

![Develop locally, run in Fabric: the same project in two places](images/05-local-vs-fabric.png)

1. **Create the job.** In your workspace choose New item, search for dbt job, give it a name and point it at the gold Warehouse.
2. **Notice what you don't do.** No Python install. No `profiles.yml`. Fabric builds the connection for you. You pick the adapter, the connection and the schema in the dbt configurations panel.
3. **Bring your project in.** Point the job at this GitHub repo and branch. Two things in Microsoft's docs trip people up: `dbt_project.yml` must be in the **root** of the repository, and the GitHub connection currently supports a **classic** personal access token only (a fine-grained token fails). The classic token needs the `repo` scope for a private repo.
4. **Run it.** Hit run. Build runs your models and tests in dependency order, same as it did locally. The Output tab shows progress and the Compiled SQL tab shows exactly what dbt sent to the Warehouse, which is handy when something breaks.
5. **Schedule it.** Use the Schedule tab, or add a dbt job activity to the pipeline after the silver notebook, so dbt runs when the ingestion finishes. That makes the pipeline a true end-to-end run: API in, gold out.

**The honest bit.** When this guide was written (November 2026) the docs I read still described the dbt job as a preview, and it targets Fabric Data Warehouse. Lakehouse as a build target and the dbt Fusion engine were both on Microsoft's roadmap. The job runs dbt Core on a managed runtime, so check which version you're getting. Check the current status before relying on any of this.

## 13. My take: local or Fabric?

Develop locally in VS Code. You get proper git and a fast loop. Then run it in the dbt job, because that's one less thing to maintain.

If you'd rather be your own CI, you can run dbt Core from GitHub Actions or Azure DevOps with a service principal. That works too. I'd just start with the option that has less to look after.

## 14. What this guide skips

Each of these deserves its own write-up:

- Incremental models and snapshots, which would turn this current-rating snapshot into a rating history
- CI/CD for dbt on Fabric
- The Lakehouse as a build target, once the dbt job supports it
- dbt Fusion on Fabric
- Surrogate keys and dbt packages. This guide uses the natural keys in the data and no packages at all, partly because the dbt job may not support packages yet.

## 15. Troubleshooting

| Problem | What to try |
| --- | --- |
| `Could not login because the authentication failed` | `authentication: CLI` uses whichever `az` account is active. If that is a different tenant from the Warehouse's, the login is rejected. Run `az account show` and check the tenant, or sign in to the right one. With several accounts, use a separate profile: `$env:AZURE_CONFIG_DIR = "$env:USERPROFILE\.azure-fabric"` then `az login` |
| dbt job fails with `Failed to download dbt project from GitHub ... NotFound` | Check that `dbt_project.yml` is in the repo root, and that the GitHub connection uses a **classic** PAT with the `repo` scope. Fine-grained tokens are not supported by the dbt job |
| `dbt debug` fails to connect | Check you have run `az login`, and `WAREHOUSE_SQL_ENDPOINT` is the Warehouse SQL connection string |
| `host` or `server` key rejected | The Learn tutorial and the dbt docs differ. Use whichever your adapter version accepts |
| `dbt` behaves unexpectedly or reports Fusion | You are running a dbt Fusion install from the PATH. Activate the virtual environment so you get dbt Core |
| Models can't find the silver tables | Check the Lakehouse name, the `fsa` schema and the table names in the portal, and that the pipeline has run. All items must be in the same workspace |
| Tables land in `gold_dim` instead of `dim` | The `generate_schema_name` macro isn't being picked up. Check `macro-paths` in `dbt_project.yml` |
| `data_tests:` is ignored | You are on dbt Core older than 1.8. Upgrade, or use `tests:` |
| Nothing builds in the Lakehouse | Expected. dbt builds into the Warehouse. A Lakehouse SQL endpoint is read-only |
| `fab auth login` fails in a script or an IDE terminal | The Fabric CLI needs a real console. Run `az login`, then `fab auth login --azure-cli` |
| A notebook fails and the pipeline only says so | `fab job run` returns the failure reason, not the cell traceback. Open the notebook run in the portal to see the error |

## 16. Data, licence and sources

**Data.** Food Standards Agency food hygiene ratings. Contains public sector information licensed under the [Open Government Licence v3.0](https://www.nationalarchives.gov.uk/doc/open-government-licence/version/3/).

**Code.** MIT licence, see [LICENSE](LICENSE).

**Sources and further reading**

- [Tutorial: Set up dbt for Fabric Data Warehouse (Microsoft Learn)](https://learn.microsoft.com/en-us/fabric/data-warehouse/tutorial-setup-dbt)
- [Microsoft Fabric Data Warehouse setup (dbt docs)](https://docs.getdbt.com/reference/warehouse-setups/fabric-setup)
- [dbt job in Microsoft Fabric (Microsoft Learn)](https://learn.microsoft.com/en-us/fabric/data-factory/dbt-job-overview)
- [Create a dbt job (Microsoft Learn)](https://learn.microsoft.com/en-nz/fabric/data-factory/dbt-job-how-to)
- [Orchestrate a dbt job in a pipeline (Microsoft Learn)](https://learn.microsoft.com/en-us/fabric/data-factory/dbt-job-activity)
- [dbt Labs and Fusion in Fabric](https://www.getdbt.com/blog/dbt-labs-integrates-dbt-fusion-engine-in-microsoft-fabric)
- [dbt and Microsoft Fabric: roadmap post (Fabric blog)](https://community.fabric.microsoft.com/t5/Fabric-Updates-Blog/dbt-Microsoft-Fabric-A-strategic-investment-in-the-modern/ba-p/5172139)
- [dbt Labs origin story (TextQL)](https://textql.com/wiki/dbt-labs) and [Silicon Republic](https://www.siliconrepublic.com/?p=1071713)
- [FSA Food Hygiene Rating Scheme API](https://api.ratings.food.gov.uk)
