//package com.pac.reactive_grpc.Util;
//
//import org.springframework.boot.ApplicationArguments;
//import org.springframework.boot.ApplicationRunner;
//import org.springframework.r2dbc.core.DatabaseClient;
//import org.springframework.stereotype.Component;
//import java.util.UUID;
//
//@Component
//public class ServerWarmUpRunner implements ApplicationRunner {
//
//    private final DatabaseClient databaseClient;
//
//    public ServerWarmUpRunner(DatabaseClient databaseClient) {
//        this.databaseClient = databaseClient;
//    }
//
//    @Override
//    public void run(ApplicationArguments args) {
//        System.out.println("[WARM-UP] Starting Eager Server Warm-up...");
//
//        this.databaseClient.sql("SELECT 1")
//                .fetch()
//                .first()
//                .doOnSuccess(result -> System.out.println("[WARM-UP] Database connection pool is warm!"))
//                .doOnError(err -> System.err.println("[WARM-UP] Database warm-up failed: " + err.getMessage()))
//                .subscribe();
//
//        // 2. Warm up UUID generation and JVM JIT compilation
//        for (int i = 0; i < 1000; i++) {
//            UUID.randomUUID().toString();
//        }
//        System.out.println("[WARM-UP] JVM JIT warm-up complete!");
//    }
//}
