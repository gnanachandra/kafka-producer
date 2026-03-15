package com.eda.kafka.controllers;

import com.eda.kafka.dto.CreateOrderRequest;
import com.eda.kafka.services.ApplicationService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/")
public class ApplicationController {

    @Autowired
    private ApplicationService applicationService;

    @PostMapping("/orders")
    public ResponseEntity<String> handleCreateOrder(@RequestBody CreateOrderRequest request) {
        applicationService.createOrderService(request);
        return ResponseEntity.ok("Create Order Request");
    }

}
