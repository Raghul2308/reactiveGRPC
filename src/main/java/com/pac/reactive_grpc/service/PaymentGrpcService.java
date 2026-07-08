package com.pac.reactive_grpc.service;

import com.google.protobuf.ByteString;
import com.pac.grpc.*;
import com.pac.reactive_grpc.constants.AppConstants;
import com.pac.reactive_grpc.repository.PaymentRepository;
import com.stripe.Stripe;
import com.stripe.exception.StripeException;
import com.stripe.model.PaymentIntent;
import com.stripe.param.PaymentIntentCreateParams;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.r2dbc.spi.ConnectionFactory;
import jakarta.persistence.EntityManager;
import jakarta.persistence.PersistenceContext;
import net.devh.boot.grpc.server.service.GrpcService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.transaction.annotation.Transactional;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.nio.ByteBuffer;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

@GrpcService
public class PaymentGrpcService extends PaymentServiceGrpc.PaymentServiceImplBase {

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private ConnectionFactory connectionFactory;

    @PersistenceContext
    private EntityManager entityManager;

    private final Counter paymentReceivedCounter;
    private final Counter paymentSuccessCounter;
    private final Counter paymentFailedCounter;
    private final Timer stripeCallTimer;

    private static final AtomicLong idCounter = new AtomicLong(1000);

    public PaymentGrpcService(PaymentRepository paymentRepository, MeterRegistry meterRegistry) {
        this.paymentRepository = paymentRepository;

        this.paymentReceivedCounter = Counter.builder("payment.requests.received")
                .description("Total incoming payment requests received by gRPC")
                .register(meterRegistry);

        this.paymentSuccessCounter = Counter.builder("payment.background.success")
                .description("Total successful background payments processed by Stripe")
                .register(meterRegistry);

        this.paymentFailedCounter = Counter.builder("payment.background.failed")
                .description("Total failed background payments")
                .register(meterRegistry);

        this.stripeCallTimer = Timer.builder("payment.stripe.latency")
                .description("Time taken to complete the Stripe network call")
                .register(meterRegistry);
    }

    @Override
    public void getPaymentStatus(GetPaymentRequest request, StreamObserver<com.pac.grpc.Payment> responseObserver) {
        paymentRepository.findById(request.getId())
                // The 'payment' variable here is the DATABASE entity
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
                // If findById returns empty, send a NOT_FOUND error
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
                            // Return response to Client immediately
                            com.pac.grpc.Payment response = com.pac.grpc.Payment.newBuilder()
                                    .setId(saved.getId())
                                    .setAmount(saved.getAmount())
                                    .setCurrency(saved.getCurrency())
                                    .setPaymentMethod(saved.getPaymentMethod())
                                    .setStatus(saved.getStatus()) // Sends "PENDING"
                                    .build();

                            responseObserver.onNext(response);
                            responseObserver.onCompleted();

                            //Trigger Stripe call asynchronously in the background
                            triggerBackgroundPayment(saved, request);
                        },
                        error -> {
                            responseObserver.onError(Status.INTERNAL.withDescription(error.getMessage()).asRuntimeException());
                        }
                );
    }

    private PaymentIntent callStripeSimulation(double amount, String currency) throws StripeException {
        Stripe.apiKey = AppConstants.STRIPE_API_KEY; // Replace with your key

        PaymentIntentCreateParams params = PaymentIntentCreateParams.builder()
                .setAmount((long) (amount * 100)) // Stripe uses cents
                .setCurrency(currency.toLowerCase())
                .setPaymentMethod("pm_card_visa") // Success simulation
                .setConfirm(true)
                .setReturnUrl("https://example.com")
                .build();

        return PaymentIntent.create(params);
    }



    private void triggerBackgroundPayment(com.pac.reactive_grpc.model.Payment paymentModel, InitiatePaymentRequest request) {
        Mono.fromCallable(() -> {
                    return stripeCallTimer.recordCallable(() ->
                            callStripeSimulation(request.getAmount(), request.getCurrency())
                    );
                })
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(intent -> {
                    paymentModel.setStatus(intent.getStatus().toUpperCase());
                    return paymentRepository.save(paymentModel.asExisting());
                })
                .flatMap(savedPayment -> {
                    paymentSuccessCounter.increment();

                    System.out.println("Database updated and Stripe call finished for payment: "
                            + savedPayment.getId() + " | Status: " + savedPayment.getStatus());

                    return Mono.just(savedPayment);
                })
                .onErrorResume(error -> {
                    paymentFailedCounter.increment();
                    System.err.println("Background payment processing failed: " + error.getMessage());

                    paymentModel.setStatus("FAILED");

                    String errorMessage = String.format("**Stripe Payment Failed**\n- **Transaction ID**: `%s`\n- **Stripe Status**: `FAILED` ❌\n- **Reason**: `%s`",
                            paymentModel.getId(), error.getMessage());

                    // Explicitly save the FAILED status to DB FIRST, then notify Discord
                    return paymentRepository.save(paymentModel.asExisting())
                            .then(Mono.error(error));
                })
                .subscribe();
    }


//
//    @Override
//    public void bulkProcessPayment(BulkInitiatePaymentRequest bulkRequest, StreamObserver<BulkPaymentResponse> responseObserver) {
//
//        //Extract the requests from the bulk payload
//        List<InitiatePaymentRequest> requests = bulkRequest.getRequestsList();
//        paymentReceivedCounter.increment(requests.size());
//
//        // Map the gRPC requests to your database Payment models
//        List<com.pac.reactive_grpc.model.Payment> paymentModels = requests.stream()
//                .map(request -> {
//                    com.pac.reactive_grpc.model.Payment paymentModel = new com.pac.reactive_grpc.model.Payment();
//                    paymentModel.setId("pay_" + idCounter.incrementAndGet());
//                    paymentModel.setAmount(request.getAmount());
//                    paymentModel.setCurrency(request.getCurrency());
//                    paymentModel.setPaymentMethod(request.getPaymentMethod());
//                    paymentModel.setStatus("PENDING");
//                    paymentModel.setNew(true);
//                    return paymentModel;
//                }).toList();
//
//        // THE ULTIMATE NATIVE R2DBC BATCH INSERT
//        Mono.usingWhen(
//                        connectionFactory.create(),
//                        connection -> {
//                            // Create a Native R2DBC Statement template
//                            io.r2dbc.spi.Statement statement = connection.createStatement(
//                                    "INSERT INTO payments (id, amount, currency, payment_method, status) VALUES (?, ?, ?, ?, ?)"
//                            );
//
//                            //Bind the values for each row
//                            for (int i = 0; i < paymentModels.size(); i++) {
//                                com.pac.reactive_grpc.model.Payment p = paymentModels.get(i);
//
//                                assert p.getId() != null;
//                                statement.bind(0, p.getId())
//                                        .bind(1, p.getAmount())
//                                        .bind(2, p.getCurrency())
//                                        .bind(3, p.getPaymentMethod())
//                                        .bind(4, p.getStatus());
//
//                                // Only call .add() if this is NOT the last item in the list
//                                if (i < paymentModels.size() - 1) {
//                                    statement.add();
//                                }
//                            }
//
//                            //Execute the batch and count the rows
//                            return Flux.from(statement.execute())
//                                    .flatMap(result -> result.getRowsUpdated())
//                                    .reduce(0L, Long::sum); // Sum up all the affected rows safely
//                        },
//                        io.r2dbc.spi.Connection::close // Always cleanly close/release the connection back to the pool
//                )
//                .subscribe(
//                        totalRowsInserted -> {
//
//                            //Building and send the gRPC Response
//                            List<com.pac.grpc.Payment> grpcResponses = paymentModels.stream()
//                                    .map(saved -> com.pac.grpc.Payment.newBuilder()
//                                            .setId(saved.getId())
//                                            .setStatus(saved.getStatus())
//                                            .setAmount(saved.getAmount())
//                                            .setPaymentMethod(saved.getPaymentMethod())
//                                            .build())
//                                    .collect(Collectors.toList());
//
//                            BulkPaymentResponse bulkResponse = BulkPaymentResponse.newBuilder()
//                                    .addAllResponses(grpcResponses)
//                                    .build();
//
//                            responseObserver.onNext(bulkResponse);
//                            responseObserver.onCompleted();
//                        },
//                        error -> {
//                            // Handle any database or connection errors cleanly
//                            responseObserver.onError(Status.INTERNAL.withDescription("Native DB Batch Error: " + error.getMessage()).asRuntimeException());
//                        }
//                );
//    }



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

                // Periodically flush and clear session memory to save RAM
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

}
