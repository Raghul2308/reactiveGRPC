package com.pac.reactive_grpc.dto;

import lombok.Data;

@Data
public class InitiatePaymentDto {
    private Double amount;
    private String currency;
    private String paymentMethod;
}
