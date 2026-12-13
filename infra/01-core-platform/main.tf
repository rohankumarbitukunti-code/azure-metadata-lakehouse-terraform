locals {
  name_prefix = "${var.project_name}-${var.environment}"
  storage_prefix = replace(
    lower("${var.project_name}${var.environment}"),
    "/[^a-z0-9]/",
    ""
  )
  common_tags = merge(var.tags, {
    Environment = var.environment
    Project     = var.project_name
  })
}

data "azurerm_client_config" "current" {}

resource "random_string" "suffix" {
  length  = 6
  special = false
  upper   = false
}

# -----------------------------------------------------------------------------
# Resource Group
# -----------------------------------------------------------------------------
resource "azurerm_resource_group" "platform" {
  name     = "rg-${local.name_prefix}"
  location = var.location
  tags     = local.common_tags
}

# -----------------------------------------------------------------------------
# Virtual Network & Subnets (VNet-injected Databricks + Private Endpoints)
# -----------------------------------------------------------------------------
resource "azurerm_virtual_network" "core" {
  name                = "vnet-${local.name_prefix}"
  location            = azurerm_resource_group.platform.location
  resource_group_name = azurerm_resource_group.platform.name
  address_space       = var.vnet_address_space
  tags                = local.common_tags
}

resource "azurerm_network_security_group" "databricks" {
  name                = "nsg-dbx-${local.name_prefix}"
  location            = azurerm_resource_group.platform.location
  resource_group_name = azurerm_resource_group.platform.name
  tags                = local.common_tags
}

resource "azurerm_subnet" "databricks_public" {
  name                 = "snet-dbx-public"
  resource_group_name  = azurerm_resource_group.platform.name
  virtual_network_name = azurerm_virtual_network.core.name
  address_prefixes     = [var.databricks_public_subnet_cidr]

  delegation {
    name = "databricks-public-delegation"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet_network_security_group_association" "databricks_public" {
  subnet_id                 = azurerm_subnet.databricks_public.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

resource "azurerm_subnet" "databricks_private" {
  name                 = "snet-dbx-private"
  resource_group_name  = azurerm_resource_group.platform.name
  virtual_network_name = azurerm_virtual_network.core.name
  address_prefixes     = [var.databricks_private_subnet_cidr]

  delegation {
    name = "databricks-private-delegation"
    service_delegation {
      name = "Microsoft.Databricks/workspaces"
      actions = [
        "Microsoft.Network/virtualNetworks/subnets/join/action",
        "Microsoft.Network/virtualNetworks/subnets/prepareNetworkPolicies/action",
        "Microsoft.Network/virtualNetworks/subnets/unprepareNetworkPolicies/action",
      ]
    }
  }
}

resource "azurerm_subnet_network_security_group_association" "databricks_private" {
  subnet_id                 = azurerm_subnet.databricks_private.id
  network_security_group_id = azurerm_network_security_group.databricks.id
}

resource "azurerm_subnet" "private_endpoints" {
  name                 = "snet-private-endpoints"
  resource_group_name  = azurerm_resource_group.platform.name
  virtual_network_name = azurerm_virtual_network.core.name
  address_prefixes     = [var.private_endpoints_subnet_cidr]
}

# -----------------------------------------------------------------------------
# ADLS Gen2 (Bronze / Silver / Gold Medallion Containers)
# -----------------------------------------------------------------------------
resource "azurerm_storage_account" "datalake" {
  name                     = substr("st${local.storage_prefix}${random_string.suffix.result}", 0, 24)
  resource_group_name      = azurerm_resource_group.platform.name
  location                 = azurerm_resource_group.platform.location
  account_tier             = "Standard"
  account_replication_type = var.environment == "prod" ? "ZRS" : "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true
  min_tls_version          = "TLS1_2"

  blob_properties {
    delete_retention_policy {
      days = var.environment == "prod" ? 30 : 7
    }
  }

  tags = local.common_tags
}

resource "azurerm_storage_data_lake_gen2_filesystem" "medallion" {
  for_each = toset(["bronze", "silver", "gold"])

  name               = each.value
  storage_account_id = azurerm_storage_account.datalake.id
}

# -----------------------------------------------------------------------------
# Azure Key Vault (RBAC-enabled Secrets Management)
# -----------------------------------------------------------------------------
resource "azurerm_key_vault" "platform" {
  name                       = substr("kv-${local.name_prefix}-${random_string.suffix.result}", 0, 24)
  location                   = azurerm_resource_group.platform.location
  resource_group_name        = azurerm_resource_group.platform.name
  tenant_id                  = data.azurerm_client_config.current.tenant_id
  sku_name                   = "standard"
  soft_delete_retention_days = 7
  purge_protection_enabled   = var.environment == "prod"
  enable_rbac_authorization  = true
  tags                       = local.common_tags
}

resource "azurerm_role_assignment" "kv_deployer_admin" {
  scope                = azurerm_key_vault.platform.id
  role_definition_name = "Key Vault Secrets Officer"
  principal_id         = data.azurerm_client_config.current.object_id
}

# -----------------------------------------------------------------------------
# Azure Data Factory
# -----------------------------------------------------------------------------
resource "azurerm_data_factory" "orchestration" {
  name                = "adf-${local.name_prefix}-${random_string.suffix.result}"
  location            = azurerm_resource_group.platform.location
  resource_group_name = azurerm_resource_group.platform.name

  identity {
    type = "SystemAssigned"
  }

  tags = local.common_tags
}

resource "azurerm_role_assignment" "adf_kv_secrets_user" {
  scope                = azurerm_key_vault.platform.id
  role_definition_name = "Key Vault Secrets User"
  principal_id         = azurerm_data_factory.orchestration.identity[0].principal_id
}

resource "azurerm_role_assignment" "adf_datalake_contributor" {
  scope                = azurerm_storage_account.datalake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_data_factory.orchestration.identity[0].principal_id
}

# -----------------------------------------------------------------------------
# Azure Databricks Workspace (VNet-Injected + No Public IP / Secure Cluster)
# -----------------------------------------------------------------------------
resource "azurerm_databricks_workspace" "analytics" {
  name                        = "dbw-${local.name_prefix}"
  resource_group_name         = azurerm_resource_group.platform.name
  location                    = azurerm_resource_group.platform.location
  sku                         = var.databricks_sku
  managed_resource_group_name = "rg-${local.name_prefix}-dbx-managed"

  custom_parameters {
    no_public_ip                                         = true
    virtual_network_id                                   = azurerm_virtual_network.core.id
    public_subnet_name                                   = azurerm_subnet.databricks_public.name
    private_subnet_name                                  = azurerm_subnet.databricks_private.name
    public_subnet_network_security_group_association_id  = azurerm_subnet_network_security_group_association.databricks_public.id
    private_subnet_network_security_group_association_id = azurerm_subnet_network_security_group_association.databricks_private.id
  }

  tags = local.common_tags
}
