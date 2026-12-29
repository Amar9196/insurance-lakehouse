# AWS Setup

Order of operations for connecting the lakehouse to AWS (region `us-east-1`).

## 1. Authenticate
```bash
aws login --profile insurance-lakehouse     # or configure IAM Identity Center
export AWS_PROFILE=insurance-lakehouse
aws sts get-caller-identity                 # confirm the account
```

## 2. Create the cost guardrail and resources with Terraform
```bash
cd infra/terraform
cp example.tfvars terraform.tfvars          # set name_prefix (globally unique) and budget_email
terraform init
terraform plan
terraform apply
```
Creates: landing and lake S3 buckets and a monthly AWS Budget with alerts. The two Kinesis streams and the
Kinesis access role are created only with `-var enable_kinesis=true` (see section 5).
The landing bucket deletes objects after `landing_expiration_days` (default 14, set in `terraform.tfvars`).
A full refresh of the Bronze pipeline replays only the files still in the bucket, so older data comes back
only from Bronze and the lake, which are the long-term store. Raise the value if you want longer replay;
that is a storage cost decision.

## 3. Connect S3 to Unity Catalog (Databricks automated setup)
In the Databricks workspace: **Catalog > Connect > External locations > Create external location >
Automated**. Select the AWS account and the lake bucket. Databricks creates a least-privilege IAM
role, the storage credential and the external location.
Repeat for the landing bucket, or reuse the credential.

## 4. Verify
```sql
SHOW EXTERNAL LOCATIONS;
```
Then create the catalog and the landing volume on S3. `<landing-bucket>` is the Terraform output `landing_bucket`:
```bash
python scripts/apply_sql.py dev <warehouse_id> setup/01_unity_catalog.sql setup/02_landing_external_volume.sql --landing-bucket <landing-bucket>
```
Without AWS use `setup/02_landing_managed_volume.sql` instead (no flag). The full walkthrough is in [docs/GETTING_STARTED.md](GETTING_STARTED.md).
The pipelines read `/Volumes/insurance_dev/bronze/landing_vol`, so no code change is needed.
Upload data with `data/generator/upload_to_volume.sh`, then full-refresh the pipelines once.

Set the managed storage for the catalog. `setup/01_unity_catalog.sql` has no `MANAGED LOCATION`, so tables
are created in the metastore root. If the metastore has no root, or you want the data in the lake bucket,
in Catalog Explorer open the catalog, **Details > Edit managed location** and select the external location
of the lake bucket (or set the metastore root to it). Do this before the first pipeline run. Tables created
earlier stay where they are.

## 5. Kinesis (streaming demo only)
```bash
terraform apply -var enable_kinesis=true -var unity_catalog_master_role_arn=<arn> -var kinesis_role_external_id=<id>
```
The streams are encrypted with the AWS managed key `alias/aws/kinesis`. A customer-managed key would also need
`kms:Decrypt` for the Databricks role.
Then create the Unity Catalog service credential the streaming pipeline reads with:
1. **Catalog > Credentials > Create credential > Service credential**, name it `kinesis_reader` (the
   `kinesis_credential` setting in `resources/stream_pipeline.yml`).
2. Use the IAM role from the Terraform output `kinesis_role_arn`. The role trusts the Unity Catalog master role
   with the external ID you passed, and it can assume itself, as Unity Catalog requires.
3. The external ID Databricks shows for the credential must equal `kinesis_role_external_id`; if it differs, set the Terraform variable to it and apply again.
4. Test with `streaming/pipelines/kinesis_probe.py`.
Destroy the streams after the demo (`terraform apply -var enable_kinesis=false`); they cost money while idle.

## 6. Teardown
```bash
terraform destroy
```
Delete the external locations and storage credentials in Databricks, then the IAM roles it created.
