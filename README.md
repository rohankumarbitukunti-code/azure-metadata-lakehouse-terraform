# Azure Metadata-Driven Lakehouse (Terraform + Unity Catalog + DABs + Liquibase)

[![CI](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)](.github/workflows/ci.yml)
[![Terraform](https://img.shields.io/badge/IaC-Terraform%201.6%2B-7B42BC?logo=terraform&logoColor=white)](infra/)
[![Azure Databricks](https://img.shields.io/badge/Databricks-Unity%20Catalog%20%26%20DABs-FF3621?logo=databricks&logoColor=white)](databricks.yml)
[![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)](src/ingestion/metadata_loader.py)
[![Liquibase](https://img.shields.io/badge/DDL-Liquibase-2962FF)](db/changelog/db.changelog-master.xml)

## Executive Summary

An enterprise-grade, **metadata-driven Azure Lakehouse platform** engineered for multi-environment isolation (`dev` / `prod`), zero-secret identity federation, and declarative schema governance. Infrastructure is split into two clean Terraform stacks—separating core Azure networking/storage/compute from Unity Catalog metastore governance—while ingestion is driven by JSON metadata (`config/ingestion_config.json`), versioned SQL control tables (Liquibase), and Databricks Asset Bundles (DABs).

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

1. **Two-Stage Terraform State Separation (`01-core-platform` vs. `02-unity-catalog`)**: Decouples Azure foundational infrastructure (VNet, ADLS Gen2, Key Vault, ADF, Databricks Workspace) from workspace-level Unity Catalog governance (`databricks_metastore_assignment`, `databricks_catalog`, `databricks_external_location`). This prevents circular provider initialization dependencies and enables independent RBAC boundaries between cloud platform engineers and data governance leads.
2. **VNet-Injected Workspace with No Public IP**: The Databricks workspace deploys inside delegated `snet-dbx-public` and `snet-dbx-private` subnets with `no_public_ip = true` (Secure Cluster Connectivity), avoiding public worker IPs while keeping storage traffic private.
3. **Managed Identity Federation via Access Connector**: Unity Catalog accesses ADLS Gen2 through an `azurerm_databricks_access_connector` backed by a User-Assigned Managed Identity (`Storage Blob Data Contributor`)—eliminating long-lived SAS tokens or storage account keys.
4. **Metadata-Driven PySpark Engine with Watermarks & Schema Evolution**: Adding a new source entity requires only a JSON entry in `config/ingestion_config.json` (plus optional Liquibase seed) rather than writing bespoke ingestion notebooks. Incremental runs track high-watermarks, enforce or evolve schemas deterministically, and stamp every record with `_ingested_at`, `_batch_id`, and `_source_file`.
5. **Versioned Control & Audit DDL via Liquibase**: `db/changelog/db.changelog-master.xml` manages `ctl.ingestion_config`, `ctl.watermark_state`, `aud.pipeline_run_log`, and `aud.schema_evolution_log` with explicit constraints and rollback support.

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
