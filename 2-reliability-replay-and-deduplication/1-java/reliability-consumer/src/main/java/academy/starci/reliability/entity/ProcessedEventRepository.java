package academy.starci.reliability.entity;

import org.springframework.data.jpa.repository.JpaRepository;

/**
 * Spring Data JPA repository for processed_events.
 * (EN: Repository providing CRUD and unique-constraint enforcement for ProcessedEvent.)
 */
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, Long> {
}
