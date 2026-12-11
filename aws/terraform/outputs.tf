output "instance_id" {
  description = "EC2 instance ID of the demo burst/presenter host."
  value       = aws_instance.demo.id
}

output "public_ip" {
  description = "Public IPv4 address of the demo host."
  value       = aws_instance.demo.public_ip
}

output "private_ip" {
  description = "Private IPv4 address of the demo host (useful for VPC Peering / PrivateLink)."
  value       = aws_instance.demo.private_ip
}

output "presenter_url" {
  description = "URL for the 1-click Presenter Web UI."
  value       = "http://${aws_instance.demo.public_ip}:8080"
}

output "atlas_ip_allowlist_cidr" {
  description = "Single-host /32 CIDR to add to your MongoDB Atlas Project IP Access List."
  value       = "${aws_instance.demo.public_ip}/32"
}
