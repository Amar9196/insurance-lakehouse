# Governance

## Model
| Principal | Access |
|---|---|
| `data_engineer` | All privileges on bronze, silver, gold, ops and ref |
| `analyst` | Read on Gold. Customers only through `gold.dim_customer_masked`. No bronze, silver or ops. |

## PII masking
`gold.dim_customer_masked` hides personal fields from everyone outside `data_engineer` and workspace admins.

| Column | Analyst sees | Data engineer sees |
|---|---|---|
| first_name, last_name, address | `***` | real value |
| email | `***@example.com` | real value |
| dob | first day of the birth year | real value |
| zip | first 3 digits plus `**` | real value |

The check is `insurance_dev.ref.can_see_pii()`. The base table `gold.dim_customer` is not granted
to analysts. Materialized views managed by a pipeline cannot carry column masks, which is why the
masked view is the access path.

## Setup
1. In the account console (`accounts.cloud.databricks.com`): **User management > Groups**, create
   `data_engineer` and `analyst`, add users, and assign both groups to the workspace.
2. Run `governance/01_pii_masking.sql`, then `governance/02_grants.sql`.
3. Review in Catalog Explorer: **Permissions** tab on each schema, and **Lineage** on
   `gold.fact_claim`.
