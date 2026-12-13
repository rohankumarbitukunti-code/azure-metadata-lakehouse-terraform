variable "project_name" {
  description = "Short project identifier used in resource naming."
  type        = string
  default     = "lakehouse"

  validation {
    condition     = can(regex("^[a-z0-9-]{3,16}$", var.project_name))
    error_message = "project_name must be 3-16 lowercase alphanumeric characters or hyphens."
  }
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "dev"

  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be one of: dev, staging, prod."
  }
}

variable "location" {
  description = "Azure region for all core platform resources."
  type        = string
  default     = "eastus2"
}

variable "vnet_address_space" {
  description = "CIDR block for the core Lakehouse VNet."
  type        = list(string)
  default     = ["10.40.0.0/16"]
}

variable "databricks_public_subnet_cidr" {
  description = "CIDR block for Databricks host (public) subnet."
  type        = string
  default     = "10.40.1.0/24"
}

variable "databricks_private_subnet_cidr" {
  description = "CIDR block for Databricks container (private) subnet."
  type        = string
  default     = "10.40.2.0/24"
}

variable "private_endpoints_subnet_cidr" {
  description = "CIDR block for private endpoints (ADLS Gen2, Key Vault, ADF)."
  type        = string
  default     = "10.40.3.0/24"
}

variable "databricks_sku" {
  description = "Azure Databricks pricing tier (standard, premium, trial). Premium required for Unity Catalog."
  type        = string
  default     = "premium"
}

variable "tags" {
  description = "Common tags applied to all Azure resources."
  type        = map(string)
  default = {
    ManagedBy = "Terraform"
    Owner     = "DataPlatformEngineering"
    Workload  = "EnterpriseLakehouse"
  }
}
