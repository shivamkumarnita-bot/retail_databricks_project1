from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="product_catalog_v2",
    comment="Standardized product catalog with data quality rules applied"
)
@dp.expect_or_fail("valid_product_id", "product_id IS NOT NULL AND LENGTH(TRIM(product_id)) > 0")
@dp.expect_or_fail("valid_unit_price", "unit_price >= 0")
@dp.expect_or_drop("valid_product_name", "product_name IS NOT NULL AND LENGTH(TRIM(product_name)) > 0")
@dp.expect("valid_launch_date", "launch_date IS NOT NULL AND launch_date <= CURRENT_DATE()")
@dp.expect("valid_category", "category IS NOT NULL")
def product_catalog():
    """
    Standardizes product catalog data from bronze layer:
    - Trims whitespace from string columns
    - Standardizes text fields (uppercase category/subcategory/brand, titlecase names)
    - Handles null values appropriately
    - Enriches with processing metadata
    """
    
    return (
        spark.readStream.table("retail_q.postgres_bronze.product_catalog")
        
        # Standardize string fields - trim whitespace
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category", F.trim(F.upper(F.col("category"))))
        .withColumn("subcategory", F.trim(F.upper(F.col("subcategory"))))
        .withColumn("brand", F.trim(F.upper(F.col("brand"))))
        .withColumn("supplier_name", F.trim(F.col("supplier_name")))
        
        # Standardize product name to title case
        .withColumn("product_name", F.initcap(F.col("product_name")))
        .withColumn("supplier_name", F.initcap(F.col("supplier_name")))
        
        # Handle null values and provide defaults
        .withColumn("category", F.coalesce(F.col("category"), F.lit("UNKNOWN")))
        .withColumn("subcategory", F.coalesce(F.col("subcategory"), F.lit("UNKNOWN")))
        .withColumn("brand", F.coalesce(F.col("brand"), F.lit("UNKNOWN")))
        .withColumn("is_active", F.coalesce(F.col("is_active"), F.lit(True)))
        
        # Add processing metadata
        .withColumn("processed_timestamp", F.current_timestamp())
        
        # Select final column order
        .select(
            "product_id",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "unit_price",
            "supplier_name",
            "launch_date",
            "is_active",
            "updated_at",
            "processed_timestamp"
        )
    )
