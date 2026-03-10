package ru.post.PostPaymentApp.jpa;

import org.springframework.data.mongodb.repository.MongoRepository;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.data.mongodb.repository.Update;
import org.springframework.stereotype.Repository;
import ru.post.PostPaymentApp.domain.ProcessedEvent;

import java.time.LocalDateTime;

@Repository
public interface ProcessedEventRepository extends MongoRepository<ProcessedEvent, String> {

    boolean existsByEventId(String eventId);

    @Query("{ 'eventId': ?0 }")
    @Update("{ '$set': { 'status': ?1, 'updatedAt': ?2 } }")
    void updateStatus(String eventId, String status, LocalDateTime updatedAt);
}
