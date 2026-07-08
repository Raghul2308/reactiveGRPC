package com.pac.reactive_grpc.dto;
import lombok.Data;

@Data
public class PaymentStatusDto {
    private String id;              // The unique transaction ID
    private Double amount;
    private String currency;
    private String paymentMethod;
    private String status;          // e.g., "PENDING", "COMPLETED", "FAILED"
}

