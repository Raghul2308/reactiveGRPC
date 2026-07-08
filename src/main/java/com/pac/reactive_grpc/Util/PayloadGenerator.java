package com.pac.reactive_grpc.Util;

import com.pac.grpc.BulkInitiatePaymentRequest;
import com.pac.grpc.InitiatePaymentRequest;

import java.util.ArrayList;
import java.util.List;


public class PayloadGenerator {

    public static BulkInitiatePaymentRequest generateBulkRequest(int batchSize) {
        List<InitiatePaymentRequest> requestsInBatch = new ArrayList<>();

        for (int i = 0; i < batchSize; i++) {
            // Create a single payment request with some sample data
            InitiatePaymentRequest singleRequest = InitiatePaymentRequest.newBuilder()
                    .setAmount(10.0 + i) // Use a slightly different amount for each
                    .setCurrency("USD")
                    .setPaymentMethod("CREDIT_CARD")
                    .build();
            requestsInBatch.add(singleRequest);
        }

        // Build the final bulk request object
        return BulkInitiatePaymentRequest.newBuilder()
                .addAllRequests(requestsInBatch)
                .build();
    }
}

