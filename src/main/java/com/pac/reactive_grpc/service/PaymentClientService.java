//package com.pac.reactive_grpc.service;
//
//import com.google.common.util.concurrent.ListenableFuture;
//import com.pac.grpc.*;
//import com.pac.reactive_grpc.dto.InitiatePaymentDto;
//import com.pac.reactive_grpc.dto.PaymentStatusDto;
//import com.pac.reactive_grpc.dto.UpdatePaymentStatusDto;
//import io.grpc.stub.StreamObserver;
//import net.devh.boot.grpc.client.inject.GrpcClient;
//import org.springframework.stereotype.Service;
//import reactor.core.publisher.Flux;
//import reactor.core.publisher.Mono;
//import reactor.core.scheduler.Scheduler;
//import reactor.core.scheduler.Schedulers;
//
//import java.util.concurrent.CompletableFuture;
//import java.util.concurrent.ExecutorService;
//import java.util.concurrent.Executors;
//
//@Service
//public class PaymentClientService {
//
//    @GrpcClient("local-grpc-server")
//    private PaymentServiceGrpc.PaymentServiceFutureStub futureStub;
//
//    @GrpcClient("local-grpc-server")
//    private PaymentServiceGrpc.PaymentServiceBlockingStub blockingStub;
//
//    @GrpcClient("local-grpc-server")
//    private PaymentServiceGrpc.PaymentServiceStub asyncStub;
//
//    private final ExecutorService virtualThreadExecutor = Executors.newVirtualThreadPerTaskExecutor();
//    private final Scheduler virtualThreadScheduler = Schedulers.fromExecutor(virtualThreadExecutor);
//
//
//    public Mono<PaymentStatusDto> processPayment(InitiatePaymentDto dto) {
//        InitiatePaymentRequest request = InitiatePaymentRequest.newBuilder()
//                .setAmount(dto.getAmount())
//                .setCurrency(dto.getCurrency())
//                .setPaymentMethod(dto.getPaymentMethod())
//                .build();
////        return Mono.fromCallable(() -> blockingStub.processPayment(request))
////                .map(this::mapToPaymentStatusDto);
////
//        return Mono.fromCallable(() -> blockingStub.processPayment(request))
//                .subscribeOn(virtualThreadScheduler)
//                .map(this::mapToPaymentStatusDto);
//    }
//
//    public Mono<PaymentStatusDto> getPaymentStatus(String id) {
//        GetPaymentRequest request = GetPaymentRequest.newBuilder().setId(id).build();
//        var listenableFuture = futureStub.getPaymentStatus(request);
//        var completableFuture = toCompletableFuture(listenableFuture);
//
//        return Mono.fromCompletionStage(completableFuture)
//                .map(this::mapToPaymentStatusDto);
//    }
//
//    private <T> CompletableFuture<T> toCompletableFuture(ListenableFuture<T> listenableFuture) {
//        CompletableFuture<T> future = new CompletableFuture<>();
//        listenableFuture.addListener(() -> {
//            try {
//                future.complete(listenableFuture.get());
//            } catch (Exception e) {
//                Throwable cause = e.getCause() != null ? e.getCause() : e;
//                future.completeExceptionally(cause);
//            }
//        }, Executors.newSingleThreadExecutor());
//        return future;
//    }
//
//    public Flux<PaymentStatusDto> getAllPayments() {
//        return Flux.create(sink -> {
//            asyncStub.getAllPayments(com.google.protobuf.Empty.newBuilder().build(), new StreamObserver<>() {
//                @Override
//                public void onNext(Payment value) {
//                    sink.next(mapToPaymentStatusDto(value));
//                }
//
//                @Override
//                public void onError(Throwable t) {
//                    sink.error(t);
//                }
//
//                @Override
//                public void onCompleted() {
//                    sink.complete();
//                }
//            });
//        });
//    }
//
//    public Mono<PaymentStatusDto> updatePaymentStatus(String id, UpdatePaymentStatusDto dto) {
//        // Build the gRPC request from the path variable and the request body
//        UpdatePaymentStatusRequest request = UpdatePaymentStatusRequest.newBuilder()
//                .setId(id)
//                .setNewStatus(dto.getStatus())
//                .build();
////        return Mono.fromCallable(() -> blockingStub.updatePaymentStatus(request))
////                .subscribeOn(virtualThreadScheduler) // Offload to a virtual thread
////                .map(this::mapToPaymentStatusDto);
//
//        return Mono.fromCallable(() -> blockingStub.updatePaymentStatus(request))
//                .map(this::mapToPaymentStatusDto);
//    }
//
//
//    private PaymentStatusDto mapToPaymentStatusDto(Payment response) {
//        PaymentStatusDto dto = new PaymentStatusDto();
//        dto.setId(response.getId());
//        dto.setAmount(response.getAmount());
//        dto.setCurrency(response.getCurrency());
//        dto.setPaymentMethod(response.getPaymentMethod());
//        dto.setStatus(response.getStatus());
//        return dto;
//    }
//}
