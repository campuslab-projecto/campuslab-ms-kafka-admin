
package cl.duoc.campuslab.service;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@Service
public class KafkaStreamConsumer {

    // ==========================================
    // SERVICIO DE STREAMING SSE
    // ==========================================

    private final KafkaStreamService streamService;

    public KafkaStreamConsumer(
            KafkaStreamService streamService
    ) {
        this.streamService = streamService;
    }

    // ==========================================
    // ESCUCHAR EVENTOS REALES DE KAFKA
    // ==========================================

    @KafkaListener(
            topics = {
                    "campuslab.booking.events",
                    "campuslab.occupancy.events"
            },
            groupId = "campuslab-kafka-admin-stream-viewer-v1"
    )
    public void recibirEvento(
            ConsumerRecord<String, String> record
    ) {

        // ======================================
        // 1. PREPARAR LOS DATOS DEL EVENTO
        // ======================================

        Map<String, Object> evento =
                new LinkedHashMap<>();

        evento.put(
                "topic",
                record.topic()
        );

        evento.put(
                "partition",
                record.partition()
        );

        evento.put(
                "offset",
                record.offset()
        );

        evento.put(
                "key",
                record.key()
        );

        evento.put(
                "payload",
                record.value()
        );

        evento.put(
                "receivedAt",
                Instant.now().toString()
        );

        // ======================================
        // 2. ENVIAR EL EVENTO A LOS CLIENTES SSE
        // ======================================

        streamService.publicar(evento);

        // ======================================
        // 3. REGISTRAR RECEPCION EN INTELLIJ
        // ======================================

        System.out.println(
                "[CAMPUSLAB KAFKA STREAM] " +
                        "Topico: " + record.topic() +
                        " | Particion: " + record.partition() +
                        " | Offset: " + record.offset()
        );
    }
}
