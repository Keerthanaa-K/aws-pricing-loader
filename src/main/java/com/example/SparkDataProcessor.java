package com.example;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.util.List;
import java.util.Map;

public class SparkDataProcessor {

    private final SparkSession spark;

    public SparkDataProcessor() {
        this.spark = SparkSession.builder()
                .appName("AWS Pricing Loader")
                .master("local[2]")
                .config("spark.sql.warehouse.dir", "/tmp/spark-warehouse")
                .config("spark.executor.heartbeatInterval", "300000")
                .config("spark.network.timeout", "3600s")
                .config("spark.rpc.askTimeout", "3600s")
                .config("spark.driver.memory", "8g")
                .config("spark.ui.showConsoleProgress", "false")
                .getOrCreate();
    }

    public Dataset<Row> loadJsonData(String pricingFile) {
        return spark.read().option("multiline", true).json(pricingFile);
    }

    public String getVersion(Dataset<Row> df) {
        Row row = df.select("version").first();
        return row.getString(0);
    }

    public Dataset<Row> processProducts(Dataset<Row> df, Config config) {
        // Create temp view for Spark SQL
        df.createOrReplaceTempView("pricing_data");

        // Build dynamic SQL query based on config
        String selectClause = buildSelectClause(config);
        String fromClause = "FROM (SELECT explode(" + config.productsKey + ") as (sku, product) FROM pricing_data)";

        Dataset<Row> productsFlattened = spark.sql("SELECT " + selectClause + " " + fromClause);

        // Create temp view for processed products
        productsFlattened.createOrReplaceTempView("products_flattened");

        return productsFlattened;
    }

    public Dataset<Row> getDistinctServices() {
        return spark.sql("SELECT DISTINCT service FROM products_flattened");
    }

    public Dataset<Row> filterByService(String service) {
        return spark.sql(
            "SELECT * FROM products_flattened WHERE service = '" + service.replace("'", "''") + "'"
        );
    }

    public void stop() {
        spark.stop();
    }

    private String buildSelectClause(Config config) {
        StringBuilder sb = new StringBuilder();
        for (Map<String, String> col : config.fixedColumns) {
            sb.append(col.get("path")).append(" as ").append(col.get("name")).append(", ");
        }
        for (String field : config.additionalFields) {
            sb.append(field).append(", ");
        }
        if (sb.length() > 0) {
            sb.setLength(sb.length() - 2); // remove last comma space
        }
        return sb.toString();
    }
}