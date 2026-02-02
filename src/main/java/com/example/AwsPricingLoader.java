package com.example;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class AwsPricingLoader {

    public static void main(String[] args) {
        if (args.length < 1) {
            System.err.println("Usage: java AwsPricingLoader <pricing_file_path> [config_file_path]");
            System.exit(1);
        }
        String pricingFile = args[0];
        String configFile = args.length > 1 ? args[1] : "config.json";

        Config config = ConfigLoader.loadConfig(configFile);
        DatabaseManager dbManager = new DatabaseManager();
        SparkDataProcessor sparkProcessor = new SparkDataProcessor();

        try {
            // Create database and version tracking table
            dbManager.createDatabaseIfNotExists();
            dbManager.createProcessedVersionsTable();

            // Get list of JSON files
            List<Path> jsonFiles;
            Path pricingPath = Paths.get(pricingFile);
            if (Files.isDirectory(pricingPath)) {
                jsonFiles = Files.list(pricingPath)
                        .filter(p -> p.toString().endsWith(".json"))
                        .collect(Collectors.toList());
            } else {
                jsonFiles = List.of(pricingPath);
            }

            for (Path jsonFile : jsonFiles) {
                System.out.println("Processing file: " + jsonFile);

                // Load JSON data
                Dataset<Row> df = sparkProcessor.loadJsonData(jsonFile.toString());
                System.out.println("JSON data loaded for " + jsonFile);

                // Get version
                String version = sparkProcessor.getVersion(df);
                System.out.println("Version: " + version);
                if (version == null) {
                    System.err.println("Could not find version in pricing file " + jsonFile);
                    continue;
                }

                // Check if version was already processed
                if (dbManager.isVersionProcessed(version)) {
                    System.out.println("Version " + version + " already processed. Skipping.");
                    continue;
                }

                // Process data
                Dataset<Row> productsFlattened = sparkProcessor.processProducts(df, config);
                productsFlattened.cache(); // Cache to avoid recomputation
                System.out.println("Execution plan for productsFlattened:");
                productsFlattened.explain();

                // Get distinct services and process each
                Dataset<Row> services = sparkProcessor.getDistinctServices();
                services.cache();
                System.out.println("Distinct services: " + services.count());

                for (Row serviceRow : services.collectAsList()) {
                    String service = serviceRow.getString(0);
                    String tableName = getTableName(service, config.tableNameMappings);

                    // Filter for this service
                    Dataset<Row> serviceDF = sparkProcessor.filterByService(service);
                    serviceDF.cache();

                    // Create table and write data with history
                    dbManager.createTable(tableName, serviceDF.schema());
                    dbManager.writeToDBWithHistory(serviceDF, tableName);

                    serviceDF.unpersist();
                }

                services.unpersist();
                productsFlattened.unpersist();

                // Mark version as processed
                dbManager.markVersionProcessed(version);
                System.out.println("Successfully processed version " + version + " from " + jsonFile);
            }

        } catch (Exception e) {
            e.printStackTrace();
        } finally {
            sparkProcessor.stop();
        }
    }

    private static String getTableName(String service, Map<String, String> mappings) {
        String tableName = mappings.get(service);
        if (tableName == null) {
            tableName = service.toLowerCase().replaceAll("[^a-z0-9_]", "_");
        }
        return tableName;
    }
}