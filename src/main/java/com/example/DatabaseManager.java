package com.example;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.functions;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Properties;

public class DatabaseManager {

    private static final String DB_URL = "jdbc:mariadb://localhost:3306/";
    private static final String DB_NAME = "aws_pricing";
    private static final String USER = "app";
    private static final String PASSWORD = "app123";
    private final Properties connProperties;

    public DatabaseManager() {
        connProperties = new Properties();
        connProperties.setProperty("user", USER);
        connProperties.setProperty("password", PASSWORD);
    }

    public void createDatabaseIfNotExists() throws SQLException {
        try (Connection conn = DriverManager.getConnection(DB_URL, USER, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate("CREATE DATABASE IF NOT EXISTS " + DB_NAME);
        }
    }

    public void createTable(String tableName, org.apache.spark.sql.types.StructType schema) throws SQLException {
        String fullUrl = DB_URL + DB_NAME;
        try (Connection conn = DriverManager.getConnection(fullUrl, USER, PASSWORD);
             Statement stmt = conn.createStatement()) {

            // Check if table exists
            boolean tableExists = false;
            try (java.sql.ResultSet rs = stmt.executeQuery("SHOW TABLES LIKE '" + tableName + "'")) {
                tableExists = rs.next();
            }

            if (!tableExists) {
                // Build CREATE TABLE with history columns
                StringBuilder sb = new StringBuilder();
                sb.append("CREATE TABLE `").append(tableName).append("` (");
                sb.append("`id` INT AUTO_INCREMENT PRIMARY KEY, ");
                sb.append("`effective_start_date` TIMESTAMP DEFAULT CURRENT_TIMESTAMP, ");
                sb.append("`effective_end_date` TIMESTAMP NULL, ");

                for (StructField field : schema.fields()) {
                    String colName = field.name().replaceAll("[^a-zA-Z0-9_]", "_");
                    sb.append("`").append(colName).append("` TEXT, ");
                }
                sb.setLength(sb.length() - 2); // remove last comma space
                sb.append(")");

                stmt.executeUpdate(sb.toString());
            }
        }
    }

    public boolean isVersionProcessed(String version) throws SQLException {
        String fullUrl = DB_URL + DB_NAME;
        try (Connection conn = DriverManager.getConnection(fullUrl, USER, PASSWORD);
             java.sql.PreparedStatement stmt = conn.prepareStatement("SELECT COUNT(*) FROM processed_versions WHERE version = ?")) {
            stmt.setString(1, version);
            try (java.sql.ResultSet rs = stmt.executeQuery()) {
                rs.next();
                return rs.getInt(1) > 0;
            }
        }
    }

    public void markVersionProcessed(String version) throws SQLException {
        String fullUrl = DB_URL + DB_NAME;
        try (Connection conn = DriverManager.getConnection(fullUrl, USER, PASSWORD);
             java.sql.PreparedStatement stmt = conn.prepareStatement("INSERT INTO processed_versions (version, processed_at) VALUES (?, NOW())")) {
            stmt.setString(1, version);
            stmt.executeUpdate();
        }
    }

    public void createProcessedVersionsTable() throws SQLException {
        String fullUrl = DB_URL + DB_NAME;
        try (Connection conn = DriverManager.getConnection(fullUrl, USER, PASSWORD);
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(
                "CREATE TABLE IF NOT EXISTS processed_versions (" +
                "id INT AUTO_INCREMENT PRIMARY KEY, " +
                "version VARCHAR(255) UNIQUE NOT NULL, " +
                "processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP" +
                ")"
            );
        }
    }

    public void writeToDBWithHistory(Dataset<Row> df, String tableName) throws SQLException {
        String fullUrl = DB_URL + DB_NAME;
        try (Connection conn = DriverManager.getConnection(fullUrl, USER, PASSWORD);
             Statement stmt = conn.createStatement()) {
            // End all existing current records
            stmt.executeUpdate("UPDATE `" + tableName + "` SET effective_end_date = NOW() WHERE effective_end_date IS NULL");
        }

        // Add effective dates to df
        df = df.withColumn("effective_start_date", functions.current_timestamp());
        df = df.withColumn("effective_end_date", functions.lit(null));

        // Write to DB
        df.write()
            .mode("append")
            .jdbc(fullUrl, tableName, connProperties);
    }
}