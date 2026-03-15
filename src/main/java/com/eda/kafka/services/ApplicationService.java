package com.eda.kafka.services;

import com.eda.kafka.dto.CreateOrderRequest;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
public class ApplicationService {
    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;
    public void createOrderService(CreateOrderRequest request){

        for(int i=0;i<10;i++) {
           CompletableFuture<SendResult<String, Object>> result =  kafkaTemplate.send("order-events", request);
           result.whenComplete((result1, error) -> {
               log.info("Offset - {}", result1.getRecordMetadata().offset());
               log.info("Partition - {}", result1.getRecordMetadata().partition());
           });
        }
    }
}
