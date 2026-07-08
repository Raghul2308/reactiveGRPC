package com.pac.reactive_grpc.model;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Column;
import lombok.Data;

@Data
@Entity
@Table(name = "payments")
public class PaymentJPA {

    @Id
    private String id;

    private Double amount;
    private String currency;

    @Column(name = "payment_method")
    private String paymentMethod;

    private String status;

    public PaymentJPA() {
    }
}
