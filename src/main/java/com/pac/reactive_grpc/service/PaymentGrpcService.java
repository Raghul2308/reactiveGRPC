package com.pac.reactive_grpc.service;

import com.google.protobuf.Empty;
import com.pac.grpc.*;
import com.pac.reactive_grpc.repository.PaymentRepository;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@GrpcService
public class PaymentGrpcService extends PaymentServiceGrpc.PaymentServiceImplBase {

    @Autowired
    private PaymentRepository paymentRepository;

    @PersistenceContext
    private EntityManager entityManager;

    private final Counter paymentReceivedCounter;
    private final Counter paymentSuccessCounter;
    private final Counter paymentFailedCounter;

    private static final AtomicLong idCounter = new AtomicLong(1000);

    public PaymentGrpcService(PaymentRepository paymentRepository, MeterRegistry meterRegistry) {
        this.paymentRepository = paymentRepository;

        this.paymentReceivedCounter = Counter.builder("payment.requests.received")
                .description("Total incoming payment requests received by gRPC")
                .register(meterRegistry);

        this.paymentSuccessCounter = Counter.builder("payment.background.success")
                .description("Total successful background payments processed")
                .register(meterRegistry);

        this.paymentFailedCounter = Counter.builder("payment.background.failed")
                .description("Total failed background payments")
                .register(meterRegistry);
    }

    @Override
    public void getPaymentStatus(GetPaymentRequest request, StreamObserver<com.pac.grpc.Payment> responseObserver) {
        paymentRepository.findById(request.getId())
                .map(payment -> com.pac.grpc.Payment.newBuilder()
                        .setId(payment.getId())
                        .setAmount(payment.getAmount())
                        .setCurrency(payment.getCurrency())
                        .setPaymentMethod(payment.getPaymentMethod())
                        .setStatus(payment.getStatus())
                        .build())
                .subscribe(
                        responseObserver::onNext,
                        responseObserver::onError,
                        responseObserver::onCompleted
                );
    }

    @Override
    public void getAllPayments(com.google.protobuf.Empty request, StreamObserver<com.pac.grpc.Payment> responseObserver) {
        paymentRepository.findAll()
                .map(payment -> com.pac.grpc.Payment.newBuilder()
                        .setId(payment.getId())
                        .setAmount(payment.getAmount())
                        .setCurrency(payment.getCurrency())
                        .setPaymentMethod(payment.getPaymentMethod())
                        .setStatus(payment.getStatus())
                        .build())
                .subscribe(
                        responseObserver::onNext,
                        responseObserver::onError,
                        responseObserver::onCompleted
                );
    }

    @Override
    public void updatePaymentStatus(UpdatePaymentStatusRequest request, StreamObserver<com.pac.grpc.Payment> responseObserver) {
        paymentRepository.findById(request.getId())
                .flatMap(existingPayment -> {
                    existingPayment.setStatus(request.getNewStatus());
                    return paymentRepository.save(existingPayment);
                })
                .map(savedPayment -> com.pac.grpc.Payment.newBuilder()
                        .setId(savedPayment.getId())
                        .setAmount(savedPayment.getAmount())
                        .setCurrency(savedPayment.getCurrency())
                        .setPaymentMethod(savedPayment.getPaymentMethod())
                        .setStatus(savedPayment.getStatus())
                        .build())
                .switchIfEmpty(Mono.error(io.grpc.Status.NOT_FOUND
                        .withDescription("Payment not found with ID: " + request.getId())
                        .asRuntimeException()))
                .subscribe(
                        responseObserver::onNext,
                        responseObserver::onError,
                        responseObserver::onCompleted
                );
    }


    @Override
    public void processPayment(InitiatePaymentRequest request, StreamObserver<com.pac.grpc.Payment> responseObserver) {

        paymentReceivedCounter.increment();

        com.pac.reactive_grpc.model.Payment paymentModel = new com.pac.reactive_grpc.model.Payment();
        paymentModel.setId("pay_" + UUID.randomUUID().toString());
        paymentModel.setAmount(request.getAmount());
        paymentModel.setCurrency(request.getCurrency());
        paymentModel.setPaymentMethod(request.getPaymentMethod());
        paymentModel.setStatus("PENDING");
        paymentModel.setNew(true);

        paymentRepository.save(paymentModel)
                .subscribe(
                        saved -> {
                            com.pac.grpc.Payment response = com.pac.grpc.Payment.newBuilder()
                                    .setId(saved.getId())
                                    .setAmount(saved.getAmount())
                                    .setCurrency(saved.getCurrency())
                                    .setPaymentMethod(saved.getPaymentMethod())
                                    .setStatus(saved.getStatus())
                                    .build();

                            responseObserver.onNext(response);
                            responseObserver.onCompleted();

                            triggerBackgroundPayment(saved);
                        },
                        error -> {
                            responseObserver.onError(Status.INTERNAL.withDescription(error.getMessage()).asRuntimeException());
                        }
                );
    }

    private void triggerBackgroundPayment(com.pac.reactive_grpc.model.Payment paymentModel) {
        Mono.fromCallable(() -> {
                    paymentModel.setStatus("COMPLETED");
                    return paymentModel;
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(updated -> paymentRepository.save(updated.asExisting()))
                .flatMap(savedPayment -> {
                    paymentSuccessCounter.increment();
                    System.out.println("Background payment finished for: "
                            + savedPayment.getId() + " | Status: " + savedPayment.getStatus());
                    return Mono.just(savedPayment);
                })
                .onErrorResume(error -> {
                    paymentFailedCounter.increment();
                    System.err.println("Background payment processing failed: " + error.getMessage());
                    paymentModel.setStatus("FAILED");
                    return paymentRepository.save(paymentModel.asExisting())
                            .then(Mono.error(error));
                })
                .subscribe();
    }

    @Override
    @Transactional("transactionManager")
    public void bulkProcessPayment(BulkInitiatePaymentRequest bulkRequest, StreamObserver<BulkPaymentResponse> responseObserver) {
        try {
            List<InitiatePaymentRequest> requests = bulkRequest.getRequestsList();
            paymentReceivedCounter.increment(requests.size());

            List<com.pac.reactive_grpc.model.PaymentJPA> paymentModels = requests.stream()
                    .map(request -> {
                        com.pac.reactive_grpc.model.PaymentJPA paymentModel = new com.pac.reactive_grpc.model.PaymentJPA();
                        paymentModel.setId("pay_" + idCounter.incrementAndGet());
                        paymentModel.setAmount(request.getAmount());
                        paymentModel.setCurrency(request.getCurrency());
                        paymentModel.setPaymentMethod(request.getPaymentMethod());
                        paymentModel.setStatus("PENDING");
                        return paymentModel;
                    }).toList();

            int batchSize = 50;
            for (int i = 0; i < paymentModels.size(); i++) {
                entityManager.persist(paymentModels.get(i));

                if (i > 0 && i % batchSize == 0) {
                    entityManager.flush();
                    entityManager.clear();
                }
            }

            entityManager.flush();
            entityManager.clear();

            List<com.pac.grpc.Payment> grpcResponses = paymentModels.stream()
                    .map(saved -> com.pac.grpc.Payment.newBuilder()
                            .setId(saved.getId())
                            .setStatus(saved.getStatus())
                            .setAmount(saved.getAmount())
                            .setPaymentMethod(saved.getPaymentMethod())
                            .build())
                    .collect(Collectors.toList());

            BulkPaymentResponse bulkResponse = BulkPaymentResponse.newBuilder()
                    .addAllResponses(grpcResponses)
                    .build();

            responseObserver.onNext(bulkResponse);
            responseObserver.onCompleted();

        } catch (Exception error) {
            responseObserver.onError(Status.INTERNAL
                    .withDescription("EntityManager Batch Error: " + error.getMessage())
                    .asRuntimeException());
        }
    }

    @Override
    public void clearAllPayments(Empty request, StreamObserver<Empty> responseObserver) {
        paymentRepository.deleteAll()
                .subscribe(
                        unused -> {},
                        error -> responseObserver.onError(Status.INTERNAL.withDescription(error.getMessage()).asRuntimeException()),
                        () -> {
                            idCounter.set(1000);
                            responseObserver.onNext(Empty.getDefaultInstance());
                            responseObserver.onCompleted();
                        }
                );
    }
}
