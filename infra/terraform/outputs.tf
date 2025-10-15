output "raw_bucket" { value = aws_s3_bucket.raw.id }
output "curated_bucket" { value = aws_s3_bucket.curated.id }
output "anomalies_bucket" { value = aws_s3_bucket.anomalies.id }
output "kinesis_stream" { value = aws_kinesis_stream.telemetry.name }
