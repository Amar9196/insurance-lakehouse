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
Creates: landing and lake S3 buckets, two Kinesis streams, and a monthly AWS Budget with alerts.

## 3. Connect S3 to Unity Catalog (Databricks automated setup)
In the Databricks workspace: **Catalog > Connect > External locations > Create external location >
Automated**. Select the AWS account and the lake bucket. Databricks creates a least-privilege IAM
role, the storage credential and the external location.
Repeat for the landing bucket, or reuse the credential.

## 4. Verify
```sql
SHOW EXTERNAL LOCATIONS;
```
Then create an external volume on the landing bucket and re-point the pipelines to it.

## 5. Teardown
```bash
terraform destroy
```
Delete the external locations and storage credentials in Databricks, then the IAM roles it created.
