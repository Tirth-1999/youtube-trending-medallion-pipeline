Bronze Bucket Name - yt-data-pipeline-bronze-us-east-2
Silver Bucket Name - yt-data-pipeline-silver-us-east-2
Gold Bucket Name -  yt-data-pipeline-gold-us-east-2

Script Bucket - yt-data-pipeline-script-us-east-2

SNS ARN - arn:aws:sns:us-east-2:294150216522:yt-data-pipeline-alerts


Glue Bronze - yt_pipeline_bronze
Glue Silver - yt_pipeline_silver
Glue Gold -  yt_pipeline_gold

Glue Job Names:
bronze_to_silver
Silver_to_Gold


--bronze_bucket yt-data-pipeline-bronze-us-east-2
--bronze_database yt_pipeline_bronze
--bronze_table raw_statistics
--silver_bucket yt-data-pipeline-silver-us-east-2
--silver_database yt_pipeline_silver
--silver_table clean_statistics

--silver_database yt_pipeline_silver
--gold_bucket yt-data-pipeline-gold-us-east-2
--gold_database yt_pipeline_gold
