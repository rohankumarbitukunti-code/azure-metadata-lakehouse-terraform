# Azure Metadata-Driven Lakehouse (Terraform + Unity Catalog + DABs + Liquibase)

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![Terraform](https://img.shields.io/badge/IaC-Terraform%201.6%2B-7B42BC?logo=terraform&logoColor=white)](infra/)
[![Azure Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%26%20DABs-FF3621?logo=databricks&logoColor=white)](databricks.yml)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)](src/ingestion/metadata_loader.py)
[![Liquibase](https://img.shields.io/badge/DDL-Liquibase-2962FF)](db/changelog/db.changelog-master.xml)

## Executive Summary

A **metadata-driven Azure Lakehouse platform** built for isolated `dev` / `prod` environments, managed-identity storage access, and versioned schema control. Infrastructure is split into two Terraform stacks so core Azure networking, storage, and compute deploy separately from Unity Catalog metastore governance. Ingestion is driven by JSON metadata (`config/ingestion_config.json`), Liquibase-managed control and audit tables, and Databricks Asset Bundles (DABs).

## Architecture

```mermaid
flowchart LR
    subgraph AzureCore["Terraform Stack 01: Core Platform"]
        RG["Resource Group & VNet<br/>(Public/Private Subnets + NSG)"]
        KV["Azure Key Vault<br/>(RBAC Enabled)"]
        ADF["Azure Data Factory<br/>(Managed Identity)"]
        ADLS["ADLS Gen2 (HNS)<br/>bronze / silver / gold"]
        DBW["Azure Databricks Workspace<br/>(VNet-Injected, No Public IP)"]
    end

    subgraph Governance["Terraform Stack 02: Unity Catalog"]
        MI["User-Assigned Managed Identity<br/>+ Databricks Access Connector"]
        UC["Unity Catalog Metastore<br/>External Locations + Storage Creds"]
        CAT["Isolated Catalogs<br/>dev_lakehouse | prod_lakehouse"]
    end

    subgraph Runtime["DABs & Metadata Ingestion"]
        CFG["config/ingestion_config.json"]
        LB["Liquibase Control & Audit DDL<br/>ctl.* & aud.*"]
        PY["PySpark MetadataLoader<br/>Watermarks + Schema Evolution + Audit Cols"]
    end

    ADF --> ADLS
    ADF --> KV
    MI --> ADLS
    UC --> MI
    UC --> CAT
    DBW --> UC
    CFG --> PY
    LB -. tracks state .-> PY
    PY --> ADLS
```

## Key Engineering Decisions

1. **Two-Stage Terraform State Separation (`01-core-platform` vs. `02-unity-catalog`)**: Splits Azure foundational resources (VNet, ADLS Gen2, Key Vault, ADF, Databricks Workspace) from workspace-level Unity Catalog governance (`databricks_metastore_assignment`, `databricks_catalog`, `databricks_external_location`). Keeping these in separate state files avoids provider initialization ordering issues and lets cloud infra and data governance teams maintain separate RBAC boundaries.
2. **VNet-Injected Workspace with No Public IP**: Deploys the Databricks workspace into delegated `snet-dbx-public` and `snet-dbx-private` subnets with `no_public_ip = true` (Secure Cluster Connectivity), keeping cluster traffic off public IPs.
3. **Managed Identity Access via Access Connector**: Unity Catalog reads and writes ADLS Gen2 through an `azurerm_databricks_access_connector` backed by a User-Assigned Managed Identity (`Storage Blob Data Contributor`), removing the need for SAS tokens or storage account keys.
4. **Metadata-Driven PySpark Loader (`MetadataLoader`)**: Adding a new source table only requires an entry in `config/ingestion_config.json` rather than a new notebook. Incremental loads filter against stored high-watermarks, align or reject schema changes based on `schema_evolution`, and stamp `_ingested_at`, `_batch_id`, and `_source_file` on every row.
5. **Versioned Control & Audit DDL via Liquibase**: `db/changelog/db.changelog-master.xml` tracks DDL for `ctl.ingestion_config`, `ctl.watermark_state`, `aud.pipeline_run_log`, and `aud.schema_evolution_log` with explicit foreign keys, indexes, and rollback blocks.

## Repository Structure

```text
azure-metadata-lakehouse-terraform/
├── .github/workflows/ci.yml          # Ruff lint, PySpark pytest, Terraform fmt & validate
├── config/ingestion_config.json      # Entity-level metadata definitions
├── databricks.yml                    # Databricks Asset Bundle (dev & prod targets)
├── db/changelog/db.changelog-master.xml # Liquibase DDL for control & audit schemas
├── infra/
│   ├── 01-core-platform/             # RG, VNet, ADLS Gen2, Key Vault, ADF, Databricks
│   └── 02-unity-catalog/             # Metastore assignment, isolated catalogs, ext locations
├── scripts/generate_sample_data.py   # Local synthetic JSON/CSV generator
├── src/ingestion/metadata_loader.py  # Metadata-driven PySpark ingestion engine
└── tests/test_metadata_loader.py     # Local PySpark unit tests
```

## Local Quickstart (No Cloud Credentials Required)

```bash
# 1. Create virtual environment & install dependencies
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# 2. Generate synthetic landing datasets
python scripts/generate_sample_data.py --include-evolved-batch

# 3. Run the metadata-driven ingestion pipeline locally
python -m ingestion.metadata_loader \
  --config config/ingestion_config.json \
  --landing-root data/landing \
  --output-root data/bronze

# 4. Run linter and PySpark unit tests
ruff check src scripts tests
pytest
```

## Terraform Validation

```bash
cd infra/01-core-platform && terraform init -backend=false && terraform validate
cd ../02-unity-catalog  && terraform init -backend=false && terraform validate
```
