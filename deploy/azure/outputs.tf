output "public_ip" {
  value = azurerm_public_ip.main.ip_address
}

output "vm_id" {
  value = azurerm_linux_virtual_machine.main.virtual_machine_id
}

output "admin_username" {
  value = var.admin_username
}
