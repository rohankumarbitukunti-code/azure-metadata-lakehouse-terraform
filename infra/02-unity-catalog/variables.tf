variable "resource_group_name" {
  description = "Resource group name from 01-core-platform."
  type        = string
}

variable "location" {
  description = "Azure region matching the core platform and Unity Catalog metastore."
  type        = string
  default     = "eastus2"
}

variable "environment" {
  description = "Target environment for catalog isolation (dev or prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "environment must be dev or prod."
  }
}

variable "metastore_id" {
  description = "Existing regional Databricks Unity Catalog Metastore ID."
  type        = string
}

variable "databricks_workspace_numeric_id" {
  description = "Numeric Databricks workspace ID from 01-core-platform."
  type        = number
}

variable "databricks_workspace_resource_id" {
  description = "Azure Resource ID of the Databricks workspace."
  type        = string
}

variable "databricks_workspace_url" {
  description = "Databricks workspace URL."
  type        = string
}

variable "storage_account_id" {
  description = "ADLS Gen2 storage account resource ID from 01-core-platform."
  type        = string
}

variable "storage_account_name" {
  description = "ADLS Gen2 storage account name from 01-core-platform."
  type        = string
}

variable "default_catalog_name" {
  description = "Default catalog assigned to the workspace."
  type        = string
  default     = "dev_lakehouse"
}

variable "data_engineers_group" {
  description = "Unity Catalog group name granted read/write privileges on medallion schemas."
  type        = string
  default     = "data-engineers"
}

variable "analytics_readers_group" {
  description = "Unity Catalog group name granted read-only privileges on gold schemas."
  type        = string
  default     = "analytics-readers"
}

variable "tags" {
  description = "Common Azure tags."
  type        = map(string)
  default = {
    ManagedBy = "Terraform"
    Layer     = "UnityCatalogGovernance"
  }
}
