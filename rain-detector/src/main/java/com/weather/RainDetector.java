package com.weather;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import java.util.*;

public class RainDetector {
    
    public static void main(String[] args) {
        System.out.println("=== Starting Rain Detector ===");
        System.out.println("Listening for humidity > 70%...");
        
        // Consumer config
        Properties consumerProps = new Properties();
        consumerProps.put("bootstrap.servers", "localhost:9092");
        consumerProps.put("group.id", "rain-detector-group");
        consumerProps.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        consumerProps.put("auto.offset.reset", "latest");
        
        // Producer config for alerts
        Properties producerProps = new Properties();
        producerProps.put("bootstrap.servers", "localhost:9092");
        producerProps.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        producerProps.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        
        try (
            KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
            KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)
        ) {
            consumer.subscribe(Arrays.asList("weather-data"));
            System.out.println("Subscribed to weather-data topic");
            
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(1000);
                
                for (ConsumerRecord<String, String> record : records) {
                    String message = record.value();
                    
                    try {
                        // Extract humidity
                        int humidIndex = message.indexOf("\"humidity\":");
                        if (humidIndex == -1) continue;
                        
                        int start = humidIndex + 11;
                        int end = message.indexOf(",", start);
                        if (end == -1) end = message.indexOf("}", start);
                        
                        String humidityStr = message.substring(start, end).trim();
                        int humidity = Integer.parseInt(humidityStr);
                        
                        // Extract station ID
                        int stationIndex = message.indexOf("\"station_id\":");
                        String stationId = "unknown";
                        if (stationIndex != -1) {
                            int stationStart = stationIndex + 13;
                            int stationEnd = message.indexOf(",", stationStart);
                            if (stationEnd != -1) {
                                stationId = message.substring(stationStart, stationEnd).trim();
                            }
                        }
                        
                        if (humidity > 70) {
                            System.out.println("⚠️ RAIN ALERT! Station " + stationId + 
                                             " | Humidity: " + humidity + "%");
                            
                            // Send alert
                            String alertMsg = "RAIN_ALERT: Station " + stationId + 
                                            " | Humidity: " + humidity + "%";
                            
                            ProducerRecord<String, String> alert = 
                                new ProducerRecord<>("rain-alerts", stationId, alertMsg);
                            producer.send(alert);
                        }
                        
                    } catch (Exception e) {
                        System.out.println("Error parsing: " + e.getMessage());
                    }
                }
            }
            
        } catch (Exception e) {
            System.out.println("Fatal error: " + e.getMessage());
            e.printStackTrace();
        }
    }
}
