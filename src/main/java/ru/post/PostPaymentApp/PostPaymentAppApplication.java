package ru.post.PostPaymentApp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableAsync;

@EnableAsync
@SpringBootApplication
public class PostPaymentAppApplication {

	public static void main(String[] args) {
		SpringApplication.run(PostPaymentAppApplication.class, args);
	}

}
