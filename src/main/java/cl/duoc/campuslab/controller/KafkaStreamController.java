
package cl.duoc.campuslab.controller;

import cl.duoc.campuslab.service.KafkaStreamService;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Map;

@RestController
@RequestMapping("/api/kafka/stream")
public class KafkaStreamController {

    private final KafkaStreamService streamService;

    public KafkaStreamController(
            KafkaStreamService streamService
    ) {
        this.streamService = streamService;
    }

    // ==========================================
    // 1. CONEXION DE EVENTOS EN VIVO
    // ==========================================

    @GetMapping(
            produces = MediaType.TEXT_EVENT_STREAM_VALUE
    )
    public SseEmitter conectar() {
        return streamService.conectar();
    }

    // ==========================================
    // 2. ESTADO DEL STREAMING
    // ==========================================

    @GetMapping("/status")
    public Map<String, Object> estado() {

        return Map.of(
                "service", "campuslab-kafka-stream",
                "clientsConnected",
                streamService.clientesConectados()
        );
    }
}
