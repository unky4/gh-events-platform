# ADR-0031: public subnets of the default VPC, a public IP per task, no inbound rules, no NAT gateway
# (~$35/month on its own). S3 goes through a gateway endpoint, which is free (interface endpoints are not).

resource "aws_security_group" "tasks" {
  name        = "gh-events-tasks"
  description = "Outbound only: GH Archive, Glue, S3. Nothing can connect in."
  vpc_id      = data.aws_vpc.default.id

  egress {
    description = "all outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = data.aws_vpc.default.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = data.aws_route_tables.default.ids
}
