package com.pac.reactive_grpc.model;

import jakarta.persistence.Entity;
import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Transient;
import org.springframework.data.domain.Persistable;
import org.springframework.data.relational.core.mapping.Column;
import org.springframework.data.relational.core.mapping.Table;

@Data
@Table("payments")
public class Payment implements Persistable<String> {

    @Id
    private String id;

    private Double amount;
    private String currency;

    @Column("payment_method")
    private String paymentMethod;

    private String status;

    @Transient
    private boolean isNew;

    @Override
    public String getId() {
        return id;
    }

    @Override
    @Transient
    public boolean isNew() {
        return this.isNew || id == null;
    }

    public Payment asExisting() {
        this.isNew = false;
        return this;
    }
}
