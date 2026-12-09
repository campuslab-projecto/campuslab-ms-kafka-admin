package cl.duoc.campuslab.controller;

import cl.duoc.campuslab.service.KafkaStreamService;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaStreamControllerTest {

    @Test
    void estadoReportsConnectedClients() {

        KafkaStreamService streamService =
                mock(KafkaStreamService.class);

        when(streamService.clientesConectados()).thenReturn(3);

        KafkaStreamController controller =
                new KafkaStreamController(streamService);

        Map<String, Object> result = controller.estado();

        assertEquals(
                "campuslab-kafka-stream",
                result.get("service")
        );

        assertEquals(3, result.get("clientsConnected"));

        verify(streamService).clientesConectados();
    }
}