package ru.post.PostPaymentApp.jpa;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;
import ru.post.PostPaymentApp.domain.Payment;

@Repository
public interface PaymentRepository extends MongoRepository<Payment, String> {
}
