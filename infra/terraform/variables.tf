variable "region" { default = "us-east-1" }
variable "raw_bucket" { default = "og-raw" }
variable "curated_bucket" { default = "og-curated" }
variable "anomalies_bucket" { default = "og-anomalies" }
variable "kinesis_stream_name" { default = "telemetry-raw" }
