package com.pac.reactive_grpc.Util;

import com.google.protobuf.Empty;
import com.pac.grpc.BulkInitiatePaymentRequest;
import com.pac.grpc.BulkPaymentResponse;
import com.pac.grpc.InitiatePaymentRequest;
import com.pac.grpc.PaymentServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

public class PaymentLoadTester {

    public static void main(String[] args) throws InterruptedException {
        final String HOST = "127.0.0.1";
        final int PORT = 9091;
        int batchSize = 72;
        int numberOfBatches = 100;

        ManagedChannel channel = ManagedChannelBuilder.forAddress(HOST, PORT)
                .usePlaintext()
                .build();
        PaymentServiceGrpc.PaymentServiceStub asyncStub = PaymentServiceGrpc.newStub(channel);
        PaymentServiceGrpc.PaymentServiceBlockingStub blockingStub = PaymentServiceGrpc.newBlockingStub(channel);

        runBulkRequestTest(asyncStub, batchSize, numberOfBatches); // (stub, batchSize, numberOfBatches)

        System.out.println("\nCleaning up test data...");
        blockingStub.clearAllPayments(Empty.getDefaultInstance());
        System.out.println("All payment records deleted.");

//        runSingleRequestTest(asyncStub, 1000);

        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    public static void runBulkRequestTest(PaymentServiceGrpc.PaymentServiceStub asyncStub, int batchSize, int numberOfBatches) {

        final int totalPayments = batchSize * numberOfBatches;
        System.out.printf("--- Starting Bulk Load Test: %d total payments in %d batches ---\n", totalPayments, numberOfBatches);

        long totalStartTime = System.nanoTime();
        AtomicInteger successfulBatches = new AtomicInteger(0);
        AtomicInteger failedBatches = new AtomicInteger(0);

        LongAdder totalBatchLatencyNanos = new LongAdder();
        LongAdder totalRequestSizeBytes = new LongAdder();
        LongAdder totalResponseSizeBytes = new LongAdder();

        CountDownLatch latch = new CountDownLatch(numberOfBatches);

        for (int i = 1; i <= numberOfBatches; i++) {
            // Generate the bulk request payload
            BulkInitiatePaymentRequest bulkRequest = PayloadGenerator.generateBulkRequest(batchSize);

            // Track the size of the request payload
            long requestSizeBytes = bulkRequest.getSerializedSize();
            totalRequestSizeBytes.add(requestSizeBytes);

            int batchNumber = i;
            System.out.printf("Sending request %d (Request size: %.2f KB)...", batchNumber, requestSizeBytes / 1024.0);

            long batchStartTime = System.nanoTime();
            asyncStub.bulkProcessPayment(bulkRequest, new StreamObserver<>() {
                @Override
                public void onNext(BulkPaymentResponse bulkResponse) {
                    long batchLatencyNanos = System.nanoTime() - batchStartTime;
                    totalBatchLatencyNanos.add(batchLatencyNanos);

                    long responseSizeBytes = bulkResponse.getSerializedSize();
                    totalResponseSizeBytes.add(responseSizeBytes);

                    successfulBatches.incrementAndGet();
                    double batchLatencyMillis = batchLatencyNanos / 1_000_000.0;
                    System.out.printf(" Received response in %.2f ms (Response size: %.2f KB)\n", batchLatencyMillis, responseSizeBytes / 1024.0);
                }

                @Override
                public void onError(Throwable throwable) {
                    failedBatches.incrementAndGet();
                    System.err.println("\n gRPC call failed for batch " + batchNumber + ": " + throwable.getMessage());
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await();
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Bulk load test interrupted", interruptedException);
        }

        long totalEndTime = System.nanoTime();
        double totalDurationSeconds = (totalEndTime - totalStartTime) / 1_000_000_000.0;

        //Calculate the final detailed metrics
        double throughput = (double) totalPayments / totalDurationSeconds;
        double batchThroughput = (double) numberOfBatches / totalDurationSeconds;
        double averageBatchLatencyMillis = (successfulBatches.get() > 0) ? (totalBatchLatencyNanos.sum() / (double) successfulBatches.get()) / 1_000_000.0 : 0;

        //average "cost" per payment within a batch.
        double totalRequestSizeKB = totalRequestSizeBytes.sum() / 1024.0;
        double totalResponseSizeKB = totalResponseSizeBytes.sum() / 1024.0;

        //Updated and more detailed final report
        System.out.printf("Total time:              %.2f seconds\n", totalDurationSeconds);
        System.out.printf("Total Payments Sent:     %d\n", totalPayments);
        System.out.printf("Successful Requests:      %d\n", successfulBatches.get());
        System.out.printf("Failed Requests:          %d\n", failedBatches.get());
        System.out.println("------------------------------------");
        System.out.printf("RequestThroughput:              %.2f Requests per second\n", batchThroughput);
        System.out.printf("PaymentThroughput:              %.2f payments per second\n", throughput);
        System.out.printf("Avg. Latency (per Request): %.2f ms\n", averageBatchLatencyMillis);
        System.out.println("------------------------------------");
        System.out.printf("Total Data Sent:         %.2f KB\n", totalRequestSizeKB);
        System.out.printf("Total Data Received:     %.2f KB\n", totalResponseSizeKB);
    }

    public static void runSingleRequestTest(PaymentServiceGrpc.PaymentServiceStub asyncStub, int numberOfRequests) {
        System.out.printf("--- Starting Single-Request Load Test: %d Payments ---\n", numberOfRequests);

        long totalStartTime = System.nanoTime();
        LongAdder totalLatencyNanos = new LongAdder();
        AtomicInteger successfulRequests = new AtomicInteger(0);
        AtomicInteger failedRequests = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(numberOfRequests);

        for (int i = 1; i <= numberOfRequests; i++) {
            InitiatePaymentRequest request = InitiatePaymentRequest.newBuilder()
                    .setAmount(10.0 * i)
                    .setCurrency("USD")
                    .setPaymentMethod("pm_card_visa")
                    .build();

            int requestNumber = i;
            System.out.printf("Sending request %d... ", requestNumber);

            long requestStartTime = System.nanoTime();
            asyncStub.processPayment(request, new StreamObserver<>() {
                @Override
                public void onNext(com.pac.grpc.Payment payment) {
                    long requestLatency = System.nanoTime() - requestStartTime;
                    totalLatencyNanos.add(requestLatency);
                    successfulRequests.incrementAndGet();
                }

                @Override
                public void onError(Throwable throwable) {
                    System.err.println("gRPC call failed: " + throwable.getMessage());
                    failedRequests.incrementAndGet();
                    latch.countDown();
                }

                @Override
                public void onCompleted() {
                    latch.countDown();
                }
            });
        }

        try {
            latch.await();
        } catch (InterruptedException interruptedException) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Single request load test interrupted", interruptedException);
        }

        long totalEndTime = System.nanoTime();
        double totalDurationSeconds = (totalEndTime - totalStartTime) / 1_000_000_000.0;
        double averageLatencyMillis = (successfulRequests.get() > 0) ? (totalLatencyNanos.sum() / (double) successfulRequests.get()) / 1_000_000.0 : 0;
        double throughput = numberOfRequests / totalDurationSeconds;

        System.out.println("\n--- Single-Request Test Finished ---");
        System.out.printf("Total time: %.2f seconds\n", totalDurationSeconds);
        System.out.printf("Successful Requests: %d\n", successfulRequests.get());
        System.out.printf("Failed Requests: %d\n", failedRequests.get());
        System.out.printf("Average Latency: %.2f ms per request\n", averageLatencyMillis);
        System.out.printf("Throughput: %.2f requests per second\n", throughput);
    }
}

