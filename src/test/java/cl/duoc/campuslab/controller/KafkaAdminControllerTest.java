package cl.duoc.campuslab.controller;

import cl.duoc.campuslab.service.KafkaAdminService;
import cl.duoc.campuslab.service.KafkaLagService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkaAdminControllerTest {

    @Test
    void listTopicsReturnsServiceTopics() throws Exception {

        KafkaAdminService adminService =
                mock(KafkaAdminService.class);

        KafkaLagService lagService =
                mock(KafkaLagService.class);

        List<String> expected =
                List.of("campuslab.bookings", "campuslab.audit");

        when(adminService.listTopics()).thenReturn(expected);

        KafkaAdminController controller =
                new KafkaAdminController(adminService, lagService);

        List<String> actual = controller.listTopics();

        assertEquals(expected, actual);
        verify(adminService).listTopics();
    }

    @Test
    void listGroupsReturnsServiceGroups() throws Exception {

        KafkaAdminService adminService =
                mock(KafkaAdminService.class);

        KafkaLagService lagService =
                mock(KafkaLagService.class);

        List<String> expected =
                List.of("campuslab-report", "campuslab-audit");

        when(adminService.listGroups()).thenReturn(expected);

        KafkaAdminController controller =
                new KafkaAdminController(adminService, lagService);

        List<String> actual = controller.listGroups();

        assertEquals(expected, actual);
        verify(adminService).listGroups();
    }
}