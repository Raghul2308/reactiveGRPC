//package com.pac.reactive_grpc.controller;
//
//import com.pac.reactive_grpc.dto.InitiatePaymentDto;
//import com.pac.reactive_grpc.dto.PaymentStatusDto;
//import com.pac.reactive_grpc.dto.UpdatePaymentStatusDto;
//import com.pac.reactive_grpc.service.PaymentClientService;
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.web.bind.annotation.*;
//import reactor.core.publisher.Flux;
//import reactor.core.publisher.Mono;
//
//@RestController
//@RequestMapping("/api/payments")
//public class PaymentController {
//
//    @Autowired
//    private PaymentClientService paymentClientService;
//
//    @PostMapping("/process")
//    public Mono<PaymentStatusDto> processPayment(@RequestBody InitiatePaymentDto dto) {
//        return paymentClientService.processPayment(dto);
//    }
//
//    @GetMapping("/status/{id}")
//    public Mono<PaymentStatusDto> getPaymentStatus(@PathVariable String id) {
//        return paymentClientService.getPaymentStatus(id);
//    }
//
//    @GetMapping("/all")
//    public Flux<PaymentStatusDto> getAllPayments() {
//        return paymentClientService.getAllPayments();
//    }
//
//    @PutMapping("/status/{id}")
//    public Mono<PaymentStatusDto> updatePaymentStatus(@PathVariable String id, @RequestBody UpdatePaymentStatusDto dto) {
//        return paymentClientService.updatePaymentStatus(id, dto);
//    }
//
//}
