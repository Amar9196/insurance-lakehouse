# Governance

## Model
| Principal | Access |
|---|---|
| `data_engineer` | All privileges on bronze, silver, gold, ops, ref and ml |
| `analyst` | Read on the Gold facts, dimensions and marts listed in `governance/02_grants.sql`. Customers only through `gold.dim_customer_masked`. Read on `ops.dq_gold_checks`, the `ops.v_*` health views and `ml.claim_severity_metrics`, which the dashboard needs. No bronze, silver or quarantine tables. |

## PII masking
`gold.dim_customer_masked` hides personal fields from everyone outside `data_engineer` and workspace admins.

| Column | Analyst sees | Data engineer sees |
|---|---|---|
| first_name, last_name, address | `***` | real value |
| email | `***` plus the original `@domain` | real value |
| dob | first day of the birth year | real value |
| zip | first 3 digits plus `**` | real value |

The check is `insurance_dev.ref.can_see_pii()`. The base table `gold.dim_customer` is not granted
to analysts. Materialized views managed by a pipeline cannot carry column masks, which is why the
masked view is the access path.

Prod uses the same account-level groups. `data_engineer` sees unmasked PII in prod as well, and the masking
function checks group membership, not the environment. Separate prod groups need new groups in the account
console and a per-environment group name in `scripts/apply_sql.py` (`render`); this is not done.

## Setup
1. In the account console (`accounts.cloud.databricks.com`): **User management > Groups**, create
   `data_engineer` and `analyst`, add users, and assign both groups to the workspace.
2. Run `governance/01_pii_masking.sql`, then `governance/02_grants.sql` after `monitoring/01_health_views.sql` and the ML job, because grants on objects that do not exist yet are skipped.
3. Review in Catalog Explorer: **Permissions** tab on each schema, and **Lineage** on
   `gold.fact_claim`.

## Testing

- Analyst grants are read-only on `ops.dq_gold_checks`, the `ops.v_*` views and `ml.claim_severity_metrics`. One unit test (`tests/test_sql_files.py`) checks the text of `governance/02_grants.sql`: it covers the dashboard objects and does not mention quarantine tables.
- No automated test checks masking behavior or live grants. Masking and the analyst view of the dashboard are manual checks (`docs/ENVIRONMENTS.md`, item 6 under "Set up once").
- The live acceptance suite runs as the CLI user or a service principal, not as an `analyst`, so it cannot show what an analyst sees.
