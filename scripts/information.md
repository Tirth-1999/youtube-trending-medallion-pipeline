Bronze Bucket Name - <BRONZE_BUCKET>
Silver Bucket Name - <SILVER_BUCKET>
Gold Bucket Name - <GOLD_BUCKET>

Script Bucket - <SCRIPT_BUCKET>

SNS ARN - arn:aws:sns:<REGION>:<ACCOUNT_ID>:<ALERT_TOPIC>


Glue Bronze - <BRONZE_DATABASE>
Glue Silver - <SILVER_DATABASE>
Glue Gold - <GOLD_DATABASE>

Glue Job Names:
bronze_to_silver
Silver_to_Gold


--bronze_bucket <BRONZE_BUCKET>
--bronze_database <BRONZE_DATABASE>
--bronze_table raw_statistics
--silver_bucket <SILVER_BUCKET>
--silver_database <SILVER_DATABASE>
--silver_table clean_statistics

--silver_database <SILVER_DATABASE>
--gold_bucket <GOLD_BUCKET>
--gold_database <GOLD_DATABASE>
