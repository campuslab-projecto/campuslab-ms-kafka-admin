
package cl.duoc.campuslab.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
public class KafkaLagService {

    private final AdminClient admin;

    public KafkaLagService(AdminClient admin) {
        this.admin = admin;
    }

    // ==========================================
    // CALCULAR LAG DEL GRUPO CONSUMIDOR
    // ==========================================

    public Map<String, Object> obtenerLag(String groupId)
            throws Exception {

        if (groupId == null || groupId.isBlank()) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "El grupo consumidor es obligatorio"
            );
        }

        // 1. Verificar que el grupo exista.

        boolean existe = admin.listConsumerGroups()
                .all()
                .get(10, TimeUnit.SECONDS)
                .stream()
                .anyMatch(g -> g.groupId().equals(groupId));

        if (!existe) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND,
                    "Grupo consumidor no encontrado"
            );
        }

        // 2. Consultar la descripcion del grupo.

        ConsumerGroupDescription descripcion =
                admin.describeConsumerGroups(List.of(groupId))
                        .describedGroups()
                        .get(groupId)
                        .get(10, TimeUnit.SECONDS);

        // 3. Obtener los offsets confirmados.

        Map<TopicPartition, OffsetAndMetadata> commits =
                admin.listConsumerGroupOffsets(groupId)
                        .partitionsToOffsetAndMetadata()
                        .get(10, TimeUnit.SECONDS);

        // 4. Unir las particiones con commits
        // y las asignadas actualmente al grupo.

        Set<TopicPartition> conjunto = new HashSet<>();

        conjunto.addAll(commits.keySet());

        descripcion.members().forEach(miembro -> {
            if (miembro.assignment() != null) {
                conjunto.addAll(
                        miembro.assignment().topicPartitions()
                );
            }
        });

        // 5. Ordenar las particiones.

        List<TopicPartition> ordenadas = conjunto.stream()
                .sorted(
                        Comparator.comparing(TopicPartition::topic)
                                .thenComparingInt(
                                        TopicPartition::partition
                                )
                )
                .toList();

        // 6. Solicitar los offsets finales.

        Map<TopicPartition, OffsetSpec> solicitudes =
                new LinkedHashMap<>();

        for (TopicPartition tp : ordenadas) {
            solicitudes.put(tp, OffsetSpec.latest());
        }

        List<Map<String, Object>> particiones =
                new ArrayList<>();

        long lagConocido = 0L;
        int sinCommit = 0;

        if (!solicitudes.isEmpty()) {

            var offsetsFinales = admin.listOffsets(solicitudes)
                    .all()
                    .get(10, TimeUnit.SECONDS);

            // 7. Calcular el lag por particion.

            for (TopicPartition tp : ordenadas) {

                OffsetAndMetadata commit = commits.get(tp);

                Long confirmado = commit == null
                        ? null
                        : commit.offset();

                long finalOffset =
                        offsetsFinales.get(tp).offset();

                Long lag = confirmado == null
                        ? null
                        : Math.max(
                        0L,
                        finalOffset - confirmado
                );

                String estado;

                if (confirmado == null) {
                    estado = "SIN_COMMIT";
                    sinCommit++;
                } else if (lag == 0) {
                    estado = "AL_DIA";
                } else {
                    estado = "CON_RETRASO";
                }

                Map<String, Object> detalle =
                        new LinkedHashMap<>();

                detalle.put("topic", tp.topic());

                detalle.put(
                        "partition",
                        tp.partition()
                );

                detalle.put(
                        "committedOffset",
                        confirmado
                );

                detalle.put(
                        "endOffset",
                        finalOffset
                );

                detalle.put("lag", lag);

                detalle.put("status", estado);

                particiones.add(detalle);

                if (lag != null) {
                    lagConocido += lag;
                }
            }
        }

        // 8. Crear respuesta del endpoint.

        Map<String, Object> resultado =
                new LinkedHashMap<>();

        resultado.put("groupId", groupId);

        resultado.put(
                "groupState",
                descripcion.state().toString()
        );

        resultado.put(
                "memberCount",
                descripcion.members().size()
        );

        resultado.put(
                "totalLag",
                sinCommit == 0 ? lagConocido : null
        );

        resultado.put(
                "knownLag",
                lagConocido
        );

        resultado.put(
                "partitionCount",
                particiones.size()
        );

        resultado.put(
                "partitionsWithoutCommit",
                sinCommit
        );

        resultado.put(
                "complete",
                sinCommit == 0
                        && !particiones.isEmpty()
                        && !descripcion.members().isEmpty()
        );

        resultado.put("partitions", particiones);

        resultado.put(
                "note",
                "Se incluyen particiones con commits " +
                        "y asignaciones actuales. " +
                        "Las particiones sin commit tienen lag desconocido. " +
                        "Si el grupo no tiene miembros activos, " +
                        "la cobertura puede ser incompleta."
        );

        return resultado;
    }
}
