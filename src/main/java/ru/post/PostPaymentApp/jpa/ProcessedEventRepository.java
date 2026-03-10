package ru.post.PostPaymentApp.jpa;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.stereotype.Repository;
import ru.post.PostPaymentApp.domain.ProcessedEvent;

@Repository
public interface ProcessedEventRepository extends MongoRepository<ProcessedEvent, String> {

    boolean existsByEventId(String eventId);

    void updateStatus(String eventId, String status);
}
