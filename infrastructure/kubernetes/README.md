Templates, not a tested deployment. PostgreSQL, Kafka and object storage are assumed to be managed,
multi-AZ services. Create one Secret per workload (webhook-<name>-secrets) through your secret manager:
DATABASE_URL (all but the archiver), KAFKA_USERNAME/KAFKA_PASSWORD (all but the API),
WEBHOOK_SECRETS (API only). Give the archiver an IAM role instead of static S3 keys.
CPU-based autoscaling is a starting point; lag-based scaling (for example KEDA) suits consumers better.
Run migrate and create-topics as one-off Jobs before rollout.
