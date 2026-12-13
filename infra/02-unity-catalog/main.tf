locals {
  catalogs = {
    dev  = "dev_lakehouse"
    prod = "prod_lakehouse"
  }

  medallion_containers = ["bronze", "silver", "gold"]

  catalog_schema_matrix = merge([
    for env_key, catalog_name in local.catalogs : {
      for layer in local.medallion_containers :
      "${env_key}_${layer}" => {
        env     = env_key
        catalog = catalog_name
        schema  = layer
      }
    }
  ]...)
}

# -----------------------------------------------------------------------------
# Managed Identity + Databricks Access Connector for Unity Catalog
# -----------------------------------------------------------------------------
resource "azurerm_user_assigned_identity" "unity_catalog" {
  name                = "id-uc-lakehouse-${var.environment}"
  location            = var.location
  resource_group_name = var.resource_group_name
  tags                = var.tags
}

resource "azurerm_databricks_access_connector" "unity_catalog" {
  name                = "dbac-uc-lakehouse-${var.environment}"
  resource_group_name = var.resource_group_name
  location            = var.location

  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.unity_catalog.id]
  }

  tags = var.tags
}

resource "azurerm_role_assignment" "uc_storage_blob_contributor" {
  scope                = var.storage_account_id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.unity_catalog.principal_id
}

# -----------------------------------------------------------------------------
# Metastore Assignment
# -----------------------------------------------------------------------------
resource "databricks_metastore_assignment" "workspace" {
  metastore_id         = var.metastore_id
  workspace_id         = var.databricks_workspace_numeric_id
  default_catalog_name = var.default_catalog_name
}

# -----------------------------------------------------------------------------
# Storage Credential & External Locations (Bronze / Silver / Gold)
# -----------------------------------------------------------------------------
resource "databricks_storage_credential" "adls_uc" {
  name = "sc_adls_${var.environment}"

  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.unity_catalog.id
    managed_identity_id = azurerm_user_assigned_identity.unity_catalog.id
  }

  comment    = "Managed Identity credential for Unity Catalog external locations"
  depends_on = [databricks_metastore_assignment.workspace]
}

resource "databricks_external_location" "medallion" {
  for_each = toset(local.medallion_containers)

  name            = "ext_${var.environment}_${each.value}"
  url             = "abfss://${each.value}@${var.storage_account_name}.dfs.core.windows.net/"
  credential_name = databricks_storage_credential.adls_uc.id
  comment         = "External location for ${each.value} medallion zone (${var.environment})"

  depends_on = [
    azurerm_role_assignment.uc_storage_blob_contributor,
    databricks_storage_credential.adls_uc,
  ]
}

# -----------------------------------------------------------------------------
# Isolated Dev & Prod Catalogs + Medallion Schemas
# -----------------------------------------------------------------------------
resource "databricks_catalog" "isolated" {
  for_each = local.catalogs

  name           = each.value
  comment        = "Isolated ${each.key} Unity Catalog for the Azure Metadata Lakehouse"
  isolation_mode = "ISOLATED"

  depends_on = [databricks_metastore_assignment.workspace]
}

resource "databricks_schema" "medallion" {
  for_each = local.catalog_schema_matrix

  catalog_name = databricks_catalog.isolated[each.value.env].name
  name         = each.value.schema
  comment      = "${title(each.value.schema)} zone schema in ${each.value.catalog}"
  storage_root = "abfss://${each.value.schema}@${var.storage_account_name}.dfs.core.windows.net/${each.value.env}/"

  depends_on = [databricks_external_location.medallion]
}

# -----------------------------------------------------------------------------
# Fine-Grained Governance Grants
# -----------------------------------------------------------------------------
resource "databricks_grants" "dev_catalog" {
  catalog = databricks_catalog.isolated["dev"].name

  grant {
    principal  = var.data_engineers_group
    privileges = ["USE_CATALOG", "CREATE_SCHEMA", "USE_SCHEMA", "SELECT", "MODIFY"]
  }
}

resource "databricks_grants" "prod_catalog" {
  catalog = databricks_catalog.isolated["prod"].name

  grant {
    principal  = var.data_engineers_group
    privileges = ["USE_CATALOG", "USE_SCHEMA", "SELECT"]
  }

  grant {
    principal  = var.analytics_readers_group
    privileges = ["USE_CATALOG", "USE_SCHEMA", "SELECT"]
  }
}
