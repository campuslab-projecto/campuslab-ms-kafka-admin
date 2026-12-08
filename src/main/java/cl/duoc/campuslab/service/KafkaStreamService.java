
package cl.duoc.campuslab.service;

import org.springframework.http.MediaType;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class KafkaStreamService {

    // ==========================================
    // CONEXIONES SSE ACTIVAS
    // ==========================================

    private final Set<SseEmitter> clientes =
            ConcurrentHashMap.newKeySet();

    // Tiempo máximo de conexión: 30 minutos
    private static final long TIMEOUT =
            30L * 60L * 1000L;

    // ==========================================
    // 1. CONECTAR UN CLIENTE
    // ==========================================

    public SseEmitter conectar() {

        SseEmitter emitter = new SseEmitter(TIMEOUT);

        clientes.add(emitter);

        // Retirar cliente al cerrar conexión
        emitter.onCompletion(() ->
                clientes.remove(emitter)
        );

        // Retirar cliente al agotarse el tiempo
        emitter.onTimeout(() -> {
            clientes.remove(emitter);
            emitter.complete();
        });

        // Retirar cliente si ocurre un error
        emitter.onError(error ->
                clientes.remove(emitter)
        );

        try {

            // Confirmar conexión SSE
            emitter.send(
                    SseEmitter.event()
                            .name("connected")
                            .data(
                                    Map.of(
                                            "status", "CONNECTED",
                                            "message",
                                            "Conectado al monitor Kafka",
                                            "timestamp",
                                            Instant.now().toString()
                                    ),
                                    MediaType.APPLICATION_JSON
                            )
            );

        } catch (IOException error) {

            clientes.remove(emitter);
            emitter.completeWithError(error);
        }

        return emitter;
    }

    // ==========================================
    // 2. PUBLICAR EVENTO A CLIENTES CONECTADOS
    // ==========================================

    public void publicar(Map<String, Object> evento) {

        for (SseEmitter cliente : clientes) {

            try {

                cliente.send(
                        SseEmitter.event()
                                .name("kafka-event")
                                .data(
                                        evento,
                                        MediaType.APPLICATION_JSON
                                )
                );

            } catch (Exception error) {

                clientes.remove(cliente);

                try {
                    cliente.complete();
                } catch (Exception ignored) {
                    // La conexión ya puede estar cerrada.
                }
            }
        }
    }

    // ==========================================
    // 3. HEARTBEAT CADA 15 SEGUNDOS
    // ==========================================

    @Scheduled(fixedRate = 15000)
    public void enviarHeartbeat() {

        if (clientes.isEmpty()) {
            return;
        }

        Map<String, Object> heartbeat = Map.of(
                "status", "CONNECTED",
                "timestamp", Instant.now().toString()
        );

        for (SseEmitter cliente : clientes) {

            try {

                cliente.send(
                        SseEmitter.event()
                                .name("heartbeat")
                                .data(
                                        heartbeat,
                                        MediaType.APPLICATION_JSON
                                )
                );

            } catch (Exception error) {

                clientes.remove(cliente);

                try {
                    cliente.complete();
                } catch (Exception ignored) {
                    // La conexión ya puede estar cerrada.
                }
            }
        }
    }

    // ==========================================
    // 4. CANTIDAD DE CLIENTES CONECTADOS
    // ==========================================

    public int clientesConectados() {

        return clientes.size();
    }
}
