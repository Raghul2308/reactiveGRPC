package com.pac.reactive_grpc;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

@SpringBootApplication
@EnableJpaRepositories(basePackages = "com.pac.reactive_grpc.jpa.repository")
public class ReactiveGrpcApplication {

	public static void main(String[] args) {
		SpringApplication.run(ReactiveGrpcApplication.class, args);
	}

}
