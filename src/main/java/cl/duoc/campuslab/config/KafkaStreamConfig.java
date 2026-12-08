
package cl.duoc.campuslab.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableKafka
@EnableScheduling
public class KafkaStreamConfig {

    // Habilita consumidores Kafka mediante @KafkaListener
    // y tareas programadas mediante @Scheduled.
}
