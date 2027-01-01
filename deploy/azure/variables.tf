variable "name" {
  type = string
}

variable "location" {
  type = string
}

variable "resource_group_location" {
  type = string
}

variable "vnet_cidr" {
  type = string
}

variable "ssh_allowed_cidrs" {
  type = list(string)

  validation {
    condition = length(var.ssh_allowed_cidrs) > 0 && alltrue([
      for cidr in var.ssh_allowed_cidrs : can(cidrhost(cidr, 0)) && !endswith(cidr, "/0")
    ])
    error_message = "Must be CIDR ranges, and not /0."
  }
}

variable "vm_size" {
  type = string
}

variable "os_disk_type" {
  type = string
}

variable "os_disk_size_gb" {
  type = number
}

variable "admin_username" {
  type = string
}

variable "ssh_public_key_file" {
  type = string
}
