package com.example;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

public class ConfigLoader {

    public static Config loadConfig(String configFile) {
        ObjectMapper mapper = new ObjectMapper();
        try {
            JsonNode root = mapper.readTree(new File(configFile));
            Config config = new Config();
            config.productsKey = root.get("productsKey").asText();
            config.serviceKey = root.get("serviceKey").asText();
            config.productFamilyKey = root.get("productFamilyKey").asText();
            config.additionalFields = new ArrayList<>();
            for (JsonNode field : root.get("additionalFields")) {
                config.additionalFields.add(field.asText());
            }
            config.tableNameMappings = new HashMap<>();
            JsonNode mappings = root.get("tableNameMappings");
            if (mappings != null) {
                Iterator<Map.Entry<String, JsonNode>> fields = mappings.fields();
                while (fields.hasNext()) {
                    Map.Entry<String, JsonNode> entry = fields.next();
                    config.tableNameMappings.put(entry.getKey(), entry.getValue().asText());
                }
            }
            config.fixedColumns = new ArrayList<>();
            for (JsonNode col : root.get("fixedColumns")) {
                Map<String, String> colMap = new HashMap<>();
                colMap.put("name", col.get("name").asText());
                colMap.put("path", col.get("path").asText());
                config.fixedColumns.add(colMap);
            }
            return config;
        } catch (IOException e) {
            throw new RuntimeException("Failed to load config: " + configFile, e);
        }
    }
}