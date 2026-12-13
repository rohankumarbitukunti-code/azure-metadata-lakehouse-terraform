output "access_connector_id" {
  description = "Resource ID of the Azure Databricks Access Connector."
  value       = azurerm_databricks_access_connector.unity_catalog.id
}

output "managed_identity_principal_id" {
  description = "Principal ID of the Unity Catalog User-Assigned Managed Identity."
  value       = azurerm_user_assigned_identity.unity_catalog.principal_id
}

output "storage_credential_name" {
  description = "Unity Catalog storage credential name."
  value       = databricks_storage_credential.adls_uc.name
}

output "external_locations" {
  description = "Map of medallion container to Unity Catalog external location URL."
  value = {
    for k, loc in databricks_external_location.medallion :
    k => loc.url
  }
}

output "catalog_names" {
  description = "Provisioned isolated Unity Catalog names."
  value = {
    for k, cat in databricks_catalog.isolated :
    k => cat.name
  }
}
