-- PII protection: analysts read customers only through a masked view.
-- Members of data_engineer (and workspace admins) see real values.
-- Re-runnable.

CREATE OR REPLACE FUNCTION insurance_dev.ref.can_see_pii()
RETURNS BOOLEAN
COMMENT 'True for data engineers and workspace admins'
RETURN is_account_group_member('data_engineer') OR is_member('admins');

CREATE OR REPLACE VIEW insurance_dev.gold.dim_customer_masked AS
SELECT
  customer_key,
  customer_id,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN first_name ELSE '***' END AS first_name,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN last_name ELSE '***' END AS last_name,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN email
       ELSE regexp_replace(email, '^[^@]+', '***') END AS email,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN dob
       ELSE make_date(year(dob), 1, 1) END AS dob,
  gender,
  marital_status,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN address ELSE '***' END AS address,
  city,
  state,
  CASE WHEN insurance_dev.ref.can_see_pii() THEN zip
       ELSE concat(substr(zip, 1, 3), '**') END AS zip,
  risk_tier,
  valid_from,
  valid_to,
  is_current
FROM insurance_dev.gold.dim_customer;
