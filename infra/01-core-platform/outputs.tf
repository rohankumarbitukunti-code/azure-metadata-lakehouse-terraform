output "resource_group_name" {
  description = "Name of the core platform resource group."
  value       = azurerm_resource_group.platform.name
}

output "vnet_id" {
  description = "Resource ID of the core Virtual Network."
  value       = azurerm_virtual_network.core.id
}

output "storage_account_id" {
  description = "Resource ID of the ADLS Gen2 storage account."
  value       = azurerm_storage_account.datalake.id
}

output "storage_account_name" {
  description = "Name of the ADLS Gen2 storage account."
  value       = azurerm_storage_account.datalake.name
}

output "adls_container_urls" {
  description = "ABFSS URLs for the bronze, silver, and gold containers."
  value = {
    for k, fs in azurerm_storage_data_lake_gen2_filesystem.medallion :
    k => "abfss://${fs.name}@${azurerm_storage_account.datalake.name}.dfs.core.windows.net/"
  }
}

output "key_vault_uri" {
  description = "URI of the platform Azure Key Vault."
  value       = azurerm_key_vault.platform.vault_uri
}

output "data_factory_id" {
  description = "Resource ID of the Azure Data Factory instance."
  value       = azurerm_data_factory.orchestration.id
}

output "databricks_workspace_id" {
  description = "Azure resource ID of the Databricks workspace."
  value       = azurerm_databricks_workspace.analytics.id
}

output "databricks_workspace_numeric_id" {
  description = "Numeric Databricks workspace ID used for Unity Catalog metastore assignment."
  value       = azurerm_databricks_workspace.analytics.workspace_id
}

output "databricks_workspace_url" {
  description = "Workspace URL of the Azure Databricks workspace."
  value       = "https://${azurerm_databricks_workspace.analytics.workspace_url}"
}
